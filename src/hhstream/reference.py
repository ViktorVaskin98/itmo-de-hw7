import re

LEAD_TITLE = re.compile(r"\b(team\s*lead|teamlead|tech\s*lead|lead|тимлид|техлид|руководител\w*|head)\b", re.IGNORECASE)
EXPERIENCE_GRADE = {
    "Нет опыта": "junior",
    "От 1 года до 3 лет": "middle",
    "От 3 до 6 лет": "senior",
    "Более 6 лет": "senior",
}
HYBRID = re.compile(r"гибрид\w*|hybrid", re.IGNORECASE)
REMOTE = re.compile(r"удал[её]нн?\w*|удал[её]нк\w*|remote|из\s+дома", re.IGNORECASE)
OFFICE = re.compile(r"\bофис\w*|\boffice\b", re.IGNORECASE)
FORMAT_WORDS = re.compile(
    r"гибрид\w*|hybrid|удал[её]нн?\w*|удал[её]нк\w*|remote|из\s+дома|\bофис\w*|\boffice\b|гибк\w+\s+график\w*",
    re.IGNORECASE,
)


def grade_reference(name: str, experience: str | None) -> str:
    if LEAD_TITLE.search(name):
        return "lead"
    return EXPERIENCE_GRADE.get(experience or "", "unknown")


def format_reference(text: str, schedule: str | None) -> str:
    if HYBRID.search(text):
        return "гибрид"
    remote = schedule == "Удаленная работа" or bool(REMOTE.search(text))
    office = bool(OFFICE.search(text))
    if remote and office:
        return "гибрид"
    if remote:
        return "удалённо"
    if office:
        return "офис"
    return "не указано"
