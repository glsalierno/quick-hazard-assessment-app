# Names that vulture reports as unused but are intentional.
# Used with: vulture . vulture_whitelist.py --min-confidence 80

# utils/smiles_drawer.py: keyword-only option kept for API compatibility.
atom_labels  # noqa: F821, B018
