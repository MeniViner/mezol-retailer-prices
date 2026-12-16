"""Strict readers for selected XML fields."""
from .model import FeedError


def tag(node):
    return node.tag.rsplit("}", 1)[-1].lower()


def fields(node, names=None):
    result = {}
    for child in node:
        name = tag(child)
        if names is not None and name not in names:
            continue
        if name in result:
            raise FeedError(f"Repeated XML field: {name}")
        result[name] = child
    return result


def value(elements, *names):
    matches = [elements[name] for name in names if name in elements]
    if any(len(node) for node in matches):
        raise FeedError(f"Expected a scalar: {names[0]}")
    texts = {(node.text or "").strip() for node in matches} - {""}
    if len(texts) > 1:
        raise FeedError(f"Conflicting aliases: {names[0]}")
    return next(iter(texts), None)


def records(container, name):
    if container is None or (container.text or "").strip():
        raise FeedError(f"Invalid {name} container")
    for node in container:
        if tag(node) != name or (node.tail or "").strip():
            raise FeedError(f"Unexpected entry in {name} container")
        yield node


def tree(node, *, recursive=True):
    """Preserve unknown promotion conditions, qualifiers and repeated children."""
    return {
        "tag": tag(node),
        **({"attributes": dict(node.attrib)} if node.attrib else {}),
        **({"text": node.text.strip()} if node.text and node.text.strip() else {}),
        **({"children": [tree(child) for child in node]} if recursive and len(node) else {}),
        **({"tail": node.tail.strip()} if node.tail and node.tail.strip() else {}),
    }
