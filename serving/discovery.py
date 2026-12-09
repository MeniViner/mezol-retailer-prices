"""Deterministic matching and pagination for public catalog records."""
from hashlib import sha256
import re

from incremental.model import compact
from .model import normalized_text


# Query aliases affect discovery only. They never merge identities or approve a SKU.
ALIASES = {
    "תפוא": ("תפוחי", "אדמה"),
    "תפוחי אדמה": ("תפוא",),
    "עגבניה": ("עגבנייה",),
    "עגבנייה": ("עגבניה",),
    "חיתולים": ("טיטולים",),
    "טיטולים": ("חיתולים",),
    "איטריות": ("אטריות",),
    "אטריות": ("איטריות",),
}
HEBREW_QUOTE = re.compile(r"(?<=[א-ת])['״׳\x22](?=[א-ת])")
WORDS = re.compile(r"[0-9]+(?:[.,][0-9]+)?\s*%|[0-9]+(?:[.,][0-9]+)?|[^\W\d_]+")
EXACT_WORDS = {"ללא", "נטול", "נטולת", "כשר", "כשרה", "גלוטן", "לקטוז", "פרווה",
               "טבעוני", "טבעונית", "סוכר", "מלח", "חלבי", "בשרי", "גרם", "ליטר"}


def search_words(text):
    value = HEBREW_QUOTE.sub("", normalized_text(text))
    return tuple(word.replace(" ", "").replace(",", ".") for word in WORDS.findall(value))


def alternatives(terms):
    """Change exactly one explicit phrase and preserve every other requested word."""
    for phrase, replacement in ALIASES.items():
        words = tuple(phrase.split())
        for index in range(len(terms) - len(words) + 1):
            if terms[index:index + len(words)] == words:
                yield terms[:index] + replacement + terms[index + len(words):]
                break


def spelling_distance_one(left, right):
    # Numeric tokens, short names, size declarations and percentages must stay exact.
    if (min(len(left), len(right)) < 4 or not left.isalpha() or not right.isalpha()
            or left in EXACT_WORDS or right in EXACT_WORDS):
        return False
    if abs(len(left) - len(right)) > 1:
        return False
    if len(left) != len(right):
        short, long = sorted((left, right), key=len)
        i = next((i for i, pair in enumerate(zip(short, long)) if pair[0] != pair[1]), len(short))
        return short[i:] == long[i + 1:]
    differences = [i for i, pair in enumerate(zip(left, right)) if pair[0] != pair[1]]
    if len(differences) == 1:
        return True
    if len(differences) == 2:
        i, j = differences
        return j == i + 1 and left[i] == right[j] and left[j] == right[i]
    return False


def rank(terms, product, spelling):
    name = search_words(product["name"])
    words = (*name, *search_words(product["manufacturer"]))
    missing = [term for term in terms if not any(
        word == term if term[0].isdigit() or term in EXACT_WORDS else word.startswith(term)
        for word in words
    )]
    if missing and (not spelling or len(missing) > 1 or
                    not any(spelling_distance_one(missing[0], word) for word in words)):
        return None
    return (len(missing), -sum(term in name for term in terms), len(name), name, product["id"])


def page(rows, key, limit, cursor=None, *, accept=None, scan_limit=None):
    """An opaque cursor binds a stable order to its release, operation and filters."""
    tag = sha256(compact(key).encode()).hexdigest()[:24]
    start = 0
    if cursor is not None:
        if not isinstance(cursor, str) or not re.fullmatch(tag + r"\.[1-9][0-9]{0,8}", cursor):
            raise ValueError("Cursor belongs to another query or release")
        start = int(cursor.split(".")[1])
        if start >= len(rows):
            raise ValueError("Cursor is outside this result")
    result = []
    pos = start
    stop = min(len(rows), start + scan_limit) if scan_limit else len(rows)
    while pos < stop and len(result) < limit:
        row = rows[pos]
        pos += 1
        if accept is None or accept(row):
            result.append(row)
    return result, f"{tag}.{pos}" if pos < len(rows) else None
