"""The CDN fallback script must be pinned and carry a Subresource Integrity hash."""

import re
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / "utils" / "smiles_drawer.py"


def test_smiles_drawer_cdn_script_has_sri() -> None:
    text = SOURCE.read_text(encoding="utf-8")
    tags = re.findall(r"<script[^>]*unpkg\.com/smiles-drawer[^>]*>", text)
    assert tags, "expected the smiles-drawer CDN script tag"
    for tag in tags:
        assert re.search(r"smiles-drawer@\d+\.\d+\.\d+/", tag), tag
        assert 'integrity="sha384-' in tag, tag
        assert 'crossorigin="anonymous"' in tag, tag
