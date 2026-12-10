"""Draw one flat layer figure per product from docs/architecture.md.

Usage: products.py <repo root> <out dir>

A product is the binaries whose names share its prefix and everything they
depend on. A figure shows only the product's spine: `omitted` says which crates
are left out and why. The layers, the crates, the edges, the seams and the
specs come from the page's tables, and a binary is a crate with a src/main.rs.
Nothing is positioned by hand.
"""

import glob
import os
import re
import sys

ROOT, OUT = sys.argv[1], sys.argv[2]
PAGE = open(os.path.join(ROOT, "docs/architecture.md")).read().splitlines()

# The only hand-kept input: the products, and the crates left out for now.
PRODUCTS = [("Agentic Harness", "agent-", "agentic-harness"), ("Compute Service", "machine-", "compute-service")]
EXCLUDE = set()

INK, MID, TINT, PAPER, GRID = "#4a43e0", "#b9b6f3", "#e7e6fb", "#fbfbfb", "#eeeef6"
FONT = "'Departure Mono', ui-monospace, 'SF Mono', Menlo, monospace"
LEFT, TOP, W, GAP, WIDTH = 60, 96, 640, 10, 1040


def table(first, second):
    rows, on = [], False
    for line in PAGE:
        if not on:
            on = line.startswith(f"| {first} |") and second in line
            continue
        if line.startswith("|---"):
            continue
        if not line.startswith("|"):
            break
        rows.append([c.strip() for c in line.strip().strip("|").split("|")])
    return rows


def ticked(cell):
    return re.findall(r"`([^`]+)`", cell)


# crate -> [(dependency, optional)], in the page's order.
DEPS = {ticked(r[0])[0]: [(d.rstrip("?"), d.endswith("?")) for d in ticked(r[1] if len(r) > 1 else "")]
        for r in table("Crate", "Depends on")}
ORDER = list(DEPS)

# Layers in page order, each a list of rows: (crates, specs).
LAYERS = []
for row in table("Layer", "Component"):
    if row[0]:
        LAYERS.append((row[0], []))
    LAYERS[-1][1].append((ticked(row[2]), re.findall(r"\]\(([a-z-]+)\.md\)", row[3])))

# From the seams table: the crates that own a seam, and the crates named as
# implementing a plug point that another crate owns.
OWNERS, PROVIDERS = set(), set()
for row in table("Seam", "Owner"):
    owner = [c for c in ticked(row[1]) if c in DEPS]
    OWNERS.update(owner)
    if row[4].startswith("plug point"):
        PROVIDERS.update(c for c in ticked(row[2]) if c in DEPS and c not in owner)


def is_binary(crate):
    # Each crate sits in a group: crates/<group>/<crate>.
    return bool(glob.glob(os.path.join(ROOT, "crates", "[a-z]*", crate, "src/main.rs")))


def reach(roots, follow_optional, exclude=EXCLUDE):
    seen, stack = set(), list(roots)
    while stack:
        crate = stack.pop()
        if crate in seen or crate in exclude:
            continue
        seen.add(crate)
        stack += [d for d, optional in DEPS[crate] if follow_optional or not optional]
    return seen


def omitted(crate, required):
    """Why a crate the product reaches is not drawn, or None if it is."""
    if crate in EXCLUDE:
        return "left out by hand"
    if crate not in required:
        return "reached only through an optional dependency"
    if crate in PROVIDERS:
        return "implements a plug point another crate owns"
    if crate not in OWNERS:
        return "owns no seam"
    if not DEPS[crate]:
        return "depends on no workspace crate"
    return None


def draw(number, title, prefix, stem):
    roots = [c for c in ORDER if c.startswith(prefix) and is_binary(c)]
    required = reach(roots, False)
    everything = sorted(reach(roots, True, exclude=set()), key=ORDER.index)
    reasons = {c: omitted(c, required) for c in everything}
    shown = {c for c in everything if reasons[c] is None}

    # Each crate sits in the first layer that lists it. A layer with nothing
    # to show is left out.
    bands, placed = [], set()
    for name, rows in LAYERS:
        crates, specs = [], []
        for row_crates, row_specs in rows:
            new = [c for c in row_crates if c in shown and c not in placed]
            placed.update(new)
            crates += new
            # A crate's spec is the contract of the first row that lists it.
            # The specs of its later rows refine that one and are not drawn.
            if new:
                specs += [s for s in row_specs if s not in specs]
        if crates:
            bands.append({"name": name, "crates": sorted(crates, key=ORDER.index), "specs": specs})

    # A band sits one level above the highest band it depends on, so bands
    # that do not depend on each other share a level. A band depends through
    # every crate of its layer the product needs, the omitted ones included:
    # the substrate rests on the storage primitives through crates not drawn.
    home = {}
    for name, rows in LAYERS:
        for row_crates, _ in rows:
            for crate in row_crates:
                home.setdefault(crate, name)
    for band in bands:
        band["members"] = {c for c in required if home.get(c) == band["name"]}
        band["needs"] = set().union(*(reach([c], False) for c in band["members"])) - band["members"]

    def level(band):
        if "level" not in band:
            band["level"] = 1 + max((level(b) for b in bands if band["needs"] & b["members"]), default=-1)
        return band["level"]

    for band in bands:
        level(band)
    bands.sort(key=lambda b: b["level"])
    for i, band in enumerate(bands):
        band["number"] = i + 1
    levels = [[b for b in bands if b["level"] == n] for n in range(1 + bands[-1]["level"])]

    # Every band has the same height, so a layer of one crate reads as one
    # slab. Bands that share a level split the width by their crate counts,
    # and carry their labels below, where a level of one carries it beside.
    D = 86 if any(len(b["crates"]) > 4 for b in bands) else 64
    y = TOP
    for level in reversed(levels):
        total, x = sum(len(b["crates"]) for b in level), LEFT
        room = 34 + 13 * max(len(b["specs"]) for b in level) if len(level) > 1 else 0
        for band in level:
            band["w"] = (W - 2 * GAP * (len(level) - 1)) * len(band["crates"]) / total
            band["x"], band["y"], band["beside"] = x, y, len(level) == 1
            x += band["w"] + 2 * GAP
        bottom, foot = y + D, y + D + room
        y = foot + 30

    out = []

    def rect(x, y, w, h, fill, extra=""):
        out.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" fill="{fill}" stroke="{INK}" {extra}/>')

    def text(x, y, body, size=11, fill=INK, anchor="start", extra=""):
        out.append(f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{fill}" text-anchor="{anchor}" {extra}>{body}</text>')

    def line(x1, y1, x2, y2, dash="3 3"):
        out.append(f'<line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" stroke="{INK}" stroke-dasharray="{dash}"/>')

    def tile(x, y, w, h, label, binary, size):
        rect(x, y, w, h, INK if binary else TINT)
        # The baseline is set by hand: not every renderer honours dominant-baseline.
        text(x + w / 2, y + h / 2 + size * 0.36, label.upper(), size, PAPER if binary else INK, "middle")

    height = foot + 190
    out.append(
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" font-family="{FONT}" '
        f'stroke-width="1" stroke-linejoin="round" letter-spacing="0.6">'
        f'<defs><pattern id="grid" width="20" height="20" patternUnits="userSpaceOnUse">'
        f'<path d="M20 0H0V20" fill="none" stroke="{GRID}"/></pattern>'
        f'<pattern id="hatch" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">'
        f'<rect width="6" height="6" fill="{PAPER}"/><line x1="0" y1="0" x2="0" y2="6" stroke="{MID}"/></pattern></defs>'
        f'<rect width="{WIDTH}" height="{height}" fill="{PAPER}"/><rect width="{WIDTH}" height="{height}" fill="url(#grid)"/>'
    )
    text(40, 44, f"FIG_{number:03d}", 10)
    text(WIDTH - 40, 44, f"[ {title.upper()} ]", 10, anchor="end")

    # Two rails behind the bands, and above each band below the top level a
    # mark that the level above is built on it.
    for x in (LEFT + 40, LEFT + W - 40):
        line(x, TOP - 22, x, bottom + (22 if foot == bottom else 0))
    for band in bands:
        if band["level"] < len(levels) - 1:
            x, y = band["x"] + band["w"] / 2, band["y"] - 15
            out.append(f'<path d="M{x - 6:.1f} {y - 3:.1f}l6 6l6 -6" fill="none" stroke="{INK}"/>')

    for band in bands:
        x, y, w, crates = band["x"], band["y"], band["w"], band["crates"]
        rect(x, y, w, D, "url(#hatch)")
        rows = 1 if len(crates) <= 4 else 2
        first = (len(crates) + rows - 1) // rows
        groups = (crates[:first], crates[first:])[:rows]
        depth = (D - GAP * (rows + 1)) / rows
        widths = [(w - GAP * (len(g) + 1)) / len(g) for g in groups]
        # One size per band, the largest at which every name fits its tile.
        fit = min((tw - 16) / max(map(len, g)) for g, tw in zip(groups, widths))
        size = min(14 if rows == 1 else 11, int((fit - 0.6) / 0.6 * 2) / 2)
        for r, (group, width) in enumerate(zip(groups, widths)):
            for c, crate in enumerate(group):
                tile(x + GAP + c * (width + GAP), y + GAP + r * (depth + GAP), width, depth, crate, is_binary(crate), size)

        if band["beside"]:
            dot, tx, ty = (x + w, y + 16), x + w + 48, y + 20
            line(x + w + 8, y + 16, x + w + 40, y + 16)
        else:
            dot, tx, ty = (x + 16, y + D), x + 28, y + D + 26
            line(x + 16, y + D + 7, x + 16, y + D + 22)
        out.append(f'<circle cx="{dot[0]:.1f}" cy="{dot[1]:.1f}" r="2.5" fill="{INK}"/>')
        text(tx, ty, f"{band['number']:02d}&#160;&#160;{band['name'].upper()}", 12)
        for n, spec in enumerate(band["specs"]):
            text(tx, ty + 17 + n * 13, spec.upper(), 8.5, extra='opacity="0.65"')

    # Title block and key, below the stack.
    bx, by, bw = LEFT, foot + 50, 300
    rect(bx, by, bw, 110, PAPER)
    for dy in (44, 77):
        out.append(f'<line x1="{bx}" y1="{by + dy}" x2="{bx + bw}" y2="{by + dy}" stroke="{INK}"/>')
    text(bx + 14, by + 29, title.upper(), 18, extra='letter-spacing="4"')
    text(bx + 14, by + 65, f"{len(bands)} LAYERS&#160;&#160;·&#160;&#160;{len(shown)} OF {len(everything)} CRATES", 10)
    text(bx + 14, by + 98, "DRAWN FROM DOCS/ARCHITECTURE.MD", 8.5, extra='opacity="0.65"')

    kinds = [k for k in (False, True) if any(is_binary(c) == k for c in shown)]
    kx = LEFT + W - 150
    for n, binary in enumerate(kinds):
        ky = by + 8 + n * 34
        tile(kx, ky, 44, 20, "", binary, 1)
        text(kx + 56, ky + 14, "BINARY" if binary else "LIBRARY", 10)

    out.append("</svg>")
    path = os.path.join(OUT, stem + ".svg")
    open(path, "w").write("\n".join(out) + "\n")
    print(path)
    print("  shown  ", ", ".join(sorted(shown, key=ORDER.index)))
    for crate in everything:
        if reasons[crate]:
            print(f"  omitted {crate}: {reasons[crate]}")


for number, (title, prefix, stem) in enumerate(PRODUCTS, 1):
    draw(number, title, prefix, stem)
