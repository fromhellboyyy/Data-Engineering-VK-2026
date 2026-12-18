import html
import re

MODEL_NAME = "regex-rules-v1"

GRADE_PATTERNS = [
    ("lead", r"team ?lead|tech ?lead|\blead\b|тимлид\w*|тим ?лид\w*|тех ?лид\w*|\bлид\b|ведущ\w* (?:разработчик|программист|инженер|специалист)|руководител\w* (?:группы|команды)"),
    ("senior", r"senior|сеньор\w*|синьор\w*|сеньер\w*|старш\w* (?:разработчик|программист|инженер|специалист)"),
    ("middle", r"middle|миддл\w*|мидл\w*|\bmid\b|\bмид\b|средн\w* (?:разработчик|программист|инженер|специалист)"),
    ("junior", r"junior|джуниор\w*|\bджун\w*|\bjr\b|младш\w* (?:разработчик|программист|инженер|специалист)|начинающ\w*|стажер\w*|стажир\w*|без опыта"),
]
GRADE_RE = [(g, re.compile(p)) for g, p in GRADE_PATTERNS]

HYBRID_RE = re.compile(r"гибрид\w*|hybrid")
REMOTE_RE = re.compile(r"удаленн\w*|удаленк\w*|remote|дистанционн\w*|из дома")
OFFICE_RE = re.compile(r"\bофис\w*|\boffice\b|on-?site")


def clean(text):
    t = html.unescape(text or "")
    t = re.sub(r"<[^>]+>", " ", t)
    t = t.lower().replace("ё", "е")
    return re.sub(r"\s+", " ", t).strip()


def find_grade(text):
    best = None
    for grade, rx in GRADE_RE:
        m = rx.search(text)
        if m and (best is None or m.start() < best[0]):
            best = (m.start(), grade)
    return best[1] if best else None


def decide_grade(name, description):
    g = find_grade(clean(name))
    if g:
        return g
    g = find_grade(clean(description))
    return g or "unknown"


def decide_format(name, description):
    t = clean(name) + " " + clean(description)
    hybrid = bool(HYBRID_RE.search(t))
    remote = bool(REMOTE_RE.search(t))
    office = bool(OFFICE_RE.search(t))
    if hybrid:
        return "гибрид"
    if remote and office:
        return "гибрид"
    if remote:
        return "удалённо"
    if office:
        return "офис"
    return "не указано"
