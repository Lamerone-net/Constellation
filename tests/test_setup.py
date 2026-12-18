"""Exercise Star presets without GPU devices, Docker or external downloads."""

import argparse
import hashlib
import io
import logging
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path, PurePosixPath
from unittest.mock import Mock

import pytest

from src.polaris import polaris
from src.star import star


def hardware(**updates):
    return dict({"preset": "nvidia_dgx_spark", "budget_gib": 116, "ram_gib": 120,
                 "disk_gib": 320, "arch": "aarch64", "os": "Linux", "systemd": True,
                 "docker": "28", "star": "inactive"}, **updates)


def options(*args):
    parser = argparse.ArgumentParser()
    star.add_management(parser)
    return parser.parse_args(args)


@pytest.mark.parametrize("nv,amd,gtt,preset,budget", [
    ("NVIDIA GB10, [N/A], 580", "", 0, "nvidia_dgx_spark", 124),
    ("RTX 4090, 24576, 570", "", 0, "nvidia_cuda", 24),
    ("", "gfx1151", 53, "amd_strix_halo", 53),
    ("", "", 0, "generic_cpu", 124),
])
def test_detection(monkeypatch, tmp_path, nv, amd, gtt, preset, budget):
    monkeypatch.setattr(star.Resources, "sample", lambda self: {"ram_total_bytes": 128 * star.GIB})
    monkeypatch.setattr(star, "capture", lambda *a: {"nvidia-smi": nv, "rocminfo": amd}.get(a[0], ""))
    monkeypatch.setattr(Path, "glob", lambda self, pattern: iter([tmp_path]) if gtt else iter([]))
    monkeypatch.setattr(star, "read_sensor", lambda path: {"vendor": "0x1002",
                        "mem_info_gtt_total": str(gtt * star.GIB)}.get(path.name, ""))
    info = star.detect(tmp_path)
    assert (info["preset"], info["budget_gib"]) == (preset, budget)
    assert star.compatible(star.CATALOG["flash"], info) == (preset == "nvidia_dgx_spark")


def test_preview_is_read_only_and_reserves_disk(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(star, "detect", lambda root: hardware())
    args = options("--init", "--dry-run", "--select", "ollama,unsloth,comfy,ds4")
    star.management(tmp_path, args)
    out = capsys.readouterr().out
    assert "weights now 6" in out and "deepseek-v4-flash" in out
    monkeypatch.setattr(star, "detect", lambda root: hardware(disk_gib=47))
    with pytest.raises(ValueError, match="disk space"):
        star.management(tmp_path, args)
    assert not list(tmp_path.iterdir())


def test_resume_and_verify_download(tmp_path, monkeypatch):
    dest = tmp_path / "weights"
    part = tmp_path / "weights.part"
    url = "https://example.invalid/model"
    body = b"complete"
    digest = hashlib.sha256(body).hexdigest()

    def reply(request, timeout):
        assert request.get_header("Range") == "bytes=3-"
        stream = io.BytesIO(body[3:])
        stream.url, stream.status = url, 206
        stream.headers = {"Content-Range": "bytes 3-7/8"}
        return stream

    monkeypatch.setattr(star.urllib.request, "urlopen", reply)
    part.write_bytes(b"bad")
    with pytest.raises(ValueError, match="checksum"):
        star.download(dest, url, digest)
    assert not dest.exists() and not part.exists()
    part.write_bytes(body[:3])
    star.download(dest, url, digest)
    assert dest.read_bytes() == body and not part.exists()


@pytest.mark.parametrize("preset,flag,target", [
    ("amd_strix_halo", "/dev/kfd", "strix-halo"),
    ("nvidia_dgx_spark", "--gpus", "cuda-spark"),
])
def test_generated_units(monkeypatch, preset, flag, target):
    monkeypatch.setattr(star.shutil, "which", lambda tool: "/usr/bin/" + tool)
    hw = hardware(preset=preset, comfy_image="local:test")
    assert star.ds4_target(hw) == target
    for service in star.PORTS:
        unit = star.unit_text(PurePosixPath("/root/star setup"), service, hw)
        assert "127.0.0.1" in unit and "POLARIS_TOKEN" not in unit
        if service in ("ollama", "comfy"):
            assert flag in unit and "--privileged" not in unit
        if service == "unsloth":
            assert "--disable-tools" in unit and "StandardOutput=null" in unit


def test_manual_profile_and_busy_service_preserved(monkeypatch, tmp_path):
    manual = {"profiles": [{"service": "ollama", "model": "existing", "unit": "custom.service"}]}
    star.save_config(tmp_path, manual)
    with pytest.raises(ValueError, match="manual"):
        star.install_plan(tmp_path, hardware(), manual, ["tiny"], "preload", False)
    monkeypatch.setattr(star, "check_unit", lambda *a: None)
    monkeypatch.setattr(star, "capture", lambda *a: "active")
    with pytest.raises(ValueError, match="maintenance"):
        star.install_plan(tmp_path, hardware(), manual, ["image"], "preload", False)
    assert star.inventory(tmp_path) == manual


def test_hybrid_reinstall_and_model_removal(monkeypatch, tmp_path):
    hw = hardware()
    units = tmp_path / "system"
    units.mkdir()
    monkeypatch.setattr(star, "UNIT_DIR", units)
    monkeypatch.setattr(star, "prepare_host", lambda *a: None)
    monkeypatch.setattr(star, "setup_lock", lambda *a: nullcontext())
    monkeypatch.setattr(star, "execute", lambda *a, **k: None)
    monkeypatch.setattr(star, "capture", lambda *a: "")
    monkeypatch.setattr(star, "port_open", lambda *a: False)
    monkeypatch.setattr(star, "detect", lambda root: hw)
    if sys.platform == "win32":
        monkeypatch.setattr(Path, "symlink_to", lambda *a: None)
        monkeypatch.setattr(star, "unit_text", lambda *a: star.UNIT_HEADER + "[Unit]")
    calls = Mock()
    monkeypatch.setattr(star, "provision", calls)
    config = {"profiles": [dict(service="ds4", model="other", unit="manual.service")]}
    for _ in range(2):
        star.install_plan(tmp_path, hw, config, ["tiny", "image", "video"], "hybrid", False)
        config = star.inventory(tmp_path)
    assert config["startup"] == "tiny"
    assert len(config["profiles"]) == 4 and config["profiles"][0]["unit"] == "manual.service"
    assert all(c.args[1] == "tiny" for c in calls.call_args_list)
    profiles = star.load_profiles(tmp_path / "engines.json")
    assert profiles["comfy", star.VIDEO].workflow["9"]["class_type"] == "SaveAnimatedWEBP"
    star.management(tmp_path, options("--yes", "models", "remove", "video"))
    calls.assert_called_with(tmp_path, "video", remove=True)
    assert len(star.inventory(tmp_path)["profiles"]) == 3


def test_lazy_activation_only_for_registered_model(monkeypatch, tmp_path):
    star.save_config(tmp_path, {"profiles": [star.profile_entry("tiny")]})
    profiles = star.load_profiles(tmp_path / "engines.json")
    profile = next(iter(profiles.values()))
    engines = star.Engines(Mock(backends={}), profiles, "system", 15)
    events = []
    monkeypatch.setattr(star, "setup_lock", lambda *a: nullcontext())
    monkeypatch.setattr(star, "provision", lambda root, name: events.append(name))

    def control(action, unit):
        events.append(action)
        return "loaded" if action == "LoadState" else "inactive"

    monkeypatch.setattr(engines, "systemctl", control)
    engines.start_profile(profile)
    assert events[-2:] == ["tiny", "start"]
    star.save_config(tmp_path, {"profiles": []})
    with pytest.raises(star.RequestError, match="profiles_changed"):
        engines.start_profile(profile)
    assert events.count("tiny") == 1


@pytest.mark.parametrize("module", [star, polaris])
def test_logs_rotate_and_tail(tmp_path, module, capsys, monkeypatch):
    logger = logging.Logger("diagnostic", level=logging.INFO)
    monkeypatch.setattr(module, "LOG", logger)
    module.configure_log(tmp_path, "component")
    handler = logger.handlers[0]
    try:
        handler.maxBytes = 120
        for n in range(20):
            logger.info("event=example sequence=%d", n)
        module.show_log(tmp_path, "component", 1)
        assert capsys.readouterr().out.endswith("sequence=19\n")
        assert len(list((tmp_path / "logs").glob("component.log*"))) == 5
    finally:
        handler.close()


def test_media_transfer_stays_inside_job_directory(tmp_path):
    prefix = "Star-" + str(star.uuid4())
    output = tmp_path / (prefix + "_00001_.webp")
    output.write_bytes(b"sample")
    other = tmp_path / "keep.png"
    other.write_bytes(b"unrelated")
    image = {"filename": output.name, "subfolder": "", "type": "output"}
    data = {"9": {"images": [image]}}
    star.collect_media(tmp_path, prefix, data)
    assert image["data_base64"] == "c2FtcGxl" and not output.exists()
    for name in ("../keep.png", "keep.png", "Star-unrelated_00001_.png"):
        image["filename"] = name
        with pytest.raises(ValueError):
            star.collect_media(tmp_path, prefix, data)
    assert other.read_bytes() == b"unrelated"


def test_setup_does_not_log_command_secrets(monkeypatch, caplog):
    def fail(args, **kw):
        assert "POLARIS_TOKEN" not in kw["env"]
        raise subprocess.CalledProcessError(2, args, stderr="private-output")
    monkeypatch.setenv("POLARIS_TOKEN", "private-key")
    monkeypatch.setattr(subprocess, "run", fail)
    with pytest.raises(subprocess.CalledProcessError):
        star.execute("example", ["example", "private-argument"])
    assert "phase=example" in caplog.text and "exit=2" in caplog.text and "private-" not in caplog.text
