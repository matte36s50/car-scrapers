"""Work out a Bring a Trailer listing's make and model group from its address.

BaT files every listing under a make and a model group ("E46 M3", "Porsche
356A"). Listings that reach us through the canonical store carry only a title,
a year and an address such as /listing/2003-bmw-m3-coupe-326/. This reads the
answer off the listings we already hold: the ones whose address uses the same
words, for cars of about the same age, vote for their (make, model) label.

A label is only returned when the vote is clear. label() gives None otherwise,
and the caller leaves the field empty rather than filing the listing under a guess.
"""
import collections
import math
import re

YEAR = re.compile(r"^(1[89]\d\d|20\d\d)$")
SLUG = re.compile(r"/listing/([^/?#]+)")


def slug_of(url):
    m = SLUG.search(url or "")
    return m.group(1) if m else (url or "")


def words(slug):
    """'2003-bmw-m3-coupe-326' -> (2003, ('bmw','m3','coupe'))."""
    parts = [p for p in slug.lower().split("-") if p]
    # BaT numbers repeat titles: the trailing number is not part of the name
    # unless it is all there is to tell the model by ('porsche-911').
    if len(parts) > 2 and parts[-1].isdigit() and len(parts[-1]) <= 3:
        tail = parts[-1]
        parts = parts[:-1]
        if len(parts) <= 2 and YEAR.match(parts[0]):
            parts.append(tail)
    year = None
    kept = []
    for p in parts:
        if year is None and YEAR.match(p):
            year = int(p)
        else:
            kept.append(p)
    return year, tuple(kept)


class Matcher:
    def __init__(self, rows, neighbours=15):
        """rows: iterable of (slug, make, model, category)."""
        self.k = neighbours
        self.items = []
        self.index = collections.defaultdict(list)
        df = collections.Counter()
        self.cats = collections.defaultdict(collections.Counter)
        for slug, make, model, category in rows:
            if not (slug and make and model):
                continue
            year, w = words(slug)
            if not w:
                continue
            if category:
                self.cats[(make, model)][category] += 1
            i = len(self.items)
            self.items.append((year, frozenset(w), (make, model)))
            for t in set(w):
                self.index[t].append(i)
                df[t] += 1
        n = max(len(self.items), 1)
        self.idf = {t: math.log(1 + n / c) for t, c in df.items()}
        self.norm = [sum(self.idf[t] ** 2 for t in it[1]) for it in self.items]
        self.unseen = math.log(1 + n)

    def category(self, label):
        """The usual BaT category for a label: it tells motorcycles from cars."""
        c = self.cats.get(label)
        return c.most_common(1)[0][0] if c else ""

    def label(self, slug, title_year=None, model_share=0.7, make_share=0.85, min_score=0.45):
        """-> ((make, model) or None, make or None)."""
        year, w = words(slug)
        year = year or title_year
        q = set(w)
        if not q:
            return None, None
        qn = sum(self.idf.get(t, self.unseen) ** 2 for t in q)
        dot = collections.Counter()
        # Rare words choose the candidates; very common ones only add to them.
        for t in sorted((t for t in q if t in self.index), key=lambda t: len(self.index[t])):
            posting = self.index[t]
            v = self.idf[t] ** 2
            if len(posting) > 6000 and dot:
                s = set(posting) if len(dot) > 2000 else None
                for i in list(dot):
                    if (i in s) if s is not None else (t in self.items[i][1]):
                        dot[i] += v
            else:
                for i in posting:
                    dot[i] += v
        scored = []
        for i, d in dot.items():
            s = d / math.sqrt(qn * self.norm[i])
            y = self.items[i][0]
            if year and y:
                s *= math.exp(-abs(year - y) / 6.0)
            elif bool(year) != bool(y):
                s *= 0.5
            scored.append((s, i))
        if not scored:
            return None, None
        scored.sort(reverse=True)
        top = scored[: self.k]
        votes = collections.Counter()
        for s, i in top:
            votes[self.items[i][2]] += s ** 4
        total = sum(votes.values())
        makes = collections.Counter()
        for (make, _), v in votes.items():
            makes[make] += v
        if top[0][0] < min_score:
            return None, None
        make, mv = makes.most_common(1)[0]
        best, bv = votes.most_common(1)[0]
        return (best if bv / total >= model_share else None,
                make if mv / total >= make_share else None)
