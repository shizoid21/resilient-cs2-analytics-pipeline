import importlib.util
from pathlib import Path


def _load_verifier():
    path = Path(__file__).parents[1] / "scripts" / "verify_public_repo.py"
    spec = importlib.util.spec_from_file_location("public_boundary_verifier", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_credential_assignment_pattern_detects_nonempty_secrets_only():
    verifier = _load_verifier()

    assert verifier.CREDENTIAL_ASSIGNMENT_PATTERN.search(
        "SERVICE_PASSWORD=hunter2"
    )
    assert verifier.CREDENTIAL_ASSIGNMENT_PATTERN.search(
        "FOO_PRIVATE_KEY=not-a-real-key"
    )
    assert not verifier.CREDENTIAL_ASSIGNMENT_PATTERN.search(
        "FACEIT_API_TOKEN=\n"
    )
    assert not verifier.CREDENTIAL_ASSIGNMENT_PATTERN.search(
        "CREDENTIAL_ASSIGNMENT_PATTERN = re.compile(...)"
    )


def test_key_material_pattern_covers_common_private_key_headers():
    verifier = _load_verifier()

    for key_type in ("", "RSA ", "EC ", "DSA ", "OPENSSH ", "ENCRYPTED "):
        assert verifier.KEY_MATERIAL_PATTERN.search(
            f"-----BEGIN {key_type}PRIVATE KEY-----"
        )
