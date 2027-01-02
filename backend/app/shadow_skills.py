"""Skills available to private shadow requests."""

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
