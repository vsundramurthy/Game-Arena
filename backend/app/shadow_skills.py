"""Skills and profile jobs available to private shadow requests."""

ACTOR = "chatgpt"
MODEL = "gpt-5.6-luna"
MAX_CONCURRENT = 4
SKILLS = {
    "code-review": (
        "Review the supplied diff for correctness and missing test coverage. "
        "Describe concrete findings with file names and a focused fix or test. "
        "Say when the supplied evidence shows no defect."
    ),
}
# A job runs as a saved agent profile, follows the normal claim process and changes one PR.
JOBS = {
    "fix": "Fix the requested changes, failing checks or conflicts, then mark the PR ready.",
    "review": "Claim and review the exact head, then submit an App verdict.",
    "merge": "Merge the approved, green head through the GitHub App.",
    "validate": "Test the merged PR on main, then close its feedback ticket.",
}
