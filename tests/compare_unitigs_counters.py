#!/usr/bin/env python3
"""Compare the unitigs of two ggcat FASTA outputs, and their k-mer counters.

Usage: compare_unitigs_counters.py -k K A.fa[.gz] B.fa[.gz]

Each unitig is keyed by its canonical sequence, whatever the run wrote: the smaller of it and its
reverse complement, or, for a unitig whose ends overlap by k - 1 bases (a cycle, which a run can
start anywhere), the least rotation of its cycle on either strand. Its KC:i (summed k-mer count)
and km:f (mean k-mer count) fields are compared. Keys are stored as 16-byte digests, so that
large graphs fit in memory.

Prints the unitigs of each file, those only in one of them, and those whose counters differ,
with a few examples; exits with 0 when both hold the same unitigs with the same counters, else 1.
"""
import argparse
import gzip
import hashlib
import sys

RC = bytes.maketrans(b"ACGTacgt", b"TGCAtgca")


def least_rotation(s):
    """The start of the least rotation of `s` (Booth's algorithm)."""
    s2 = s + s
    failure = [-1] * len(s2)
    k = 0
    for j in range(1, len(s2)):
        sj = s2[j]
        i = failure[j - k - 1]
        while i != -1 and sj != s2[k + i + 1]:
            if sj < s2[k + i + 1]:
                k = j - i - 1
            i = failure[i]
        if sj != s2[k + i + 1]:
            if sj < s2[k]:
                k = j
            failure[j - k] = -1
        else:
            failure[j - k] = i + 1
    return k


def rotated(s):
    start = least_rotation(s)
    return s[start:] + s[:start]


def canonical(seq, k):
    rc = seq.translate(RC)[::-1]
    overlap = k - 1
    if len(seq) > overlap and seq[:overlap] == seq[-overlap:]:
        cycle = seq[: len(seq) - overlap]
        return min(rotated(cycle), rotated(cycle.translate(RC)[::-1]))
    return min(seq, rc)


def records(path):
    opener = gzip.open if path.endswith(".gz") else open
    header, parts = None, []
    with opener(path, "rb") as f:
        for line in f:
            line = line.rstrip(b"\r\n")
            if line.startswith(b">"):
                if header is not None:
                    yield header, b"".join(parts)
                header, parts = line, []
            elif line:
                parts.append(line)
    if header is not None:
        yield header, b"".join(parts)


def counters(header):
    kc = km = None
    for field in header.split()[1:]:
        if field.startswith(b"KC:i:"):
            kc = int(field[5:])
        elif field.startswith(b"km:f:"):
            km = field[5:].decode()
    return kc, km


def key_of(seq, k):
    return hashlib.blake2b(canonical(seq, k), digest_size=16).digest()


def load(path, k):
    unitigs, twice = {}, 0
    for header, seq in records(path):
        key = key_of(seq, k)
        if key in unitigs:
            twice += 1
        unitigs[key] = counters(header)
    return unitigs, twice


def find(path, k, keys):
    """The header and sequence of each unitig of `path` whose key is in `keys`."""
    found = {}
    for header, seq in records(path):
        if len(found) == len(keys):
            break
        key = key_of(seq, k)
        if key in keys:
            found[key] = (header.decode(), seq.decode())
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("-k", type=int, required=True, help="the k-mers' length")
    parser.add_argument("a")
    parser.add_argument("b")
    parser.add_argument("--examples", type=int, default=5, help="unitigs shown of each kind")
    parser.add_argument("--sequences", action="store_true", help="show their bases")
    args = parser.parse_args()

    a, a_twice = load(args.a, args.k)
    b, b_twice = load(args.b, args.k)
    only_a = [key for key in a if key not in b]
    only_b = [key for key in b if key not in a]
    kc_apart = [key for key in a if key in b and a[key][0] != b[key][0]]
    km_apart = [key for key in a if key in b and a[key][1] != b[key][1]]

    print(f"{args.a}: {len(a)} unitigs ({a_twice} keys twice)")
    print(f"{args.b}: {len(b)} unitigs ({b_twice} keys twice)")
    print(f"only in the first: {len(only_a)}; only in the second: {len(only_b)}")
    print(f"KC:i apart: {len(kc_apart)}; km:f apart: {len(km_apart)}")
    if all(value[0] is None for value in a.values()):
        print("note: the first file has no KC:i fields")

    shown = args.examples
    a_found = find(args.a, args.k, set(only_a[:shown] + kc_apart[:shown]))
    b_found = find(args.b, args.k, set(only_b[:shown] + kc_apart[:shown]))
    seq = (lambda text: text) if args.sequences else (lambda text: f"{len(text)} bases")
    for key in only_a[:shown]:
        header, bases = a_found[key]
        print(f"  only in the first: {header} {seq(bases)}")
    for key in only_b[:shown]:
        header, bases = b_found[key]
        print(f"  only in the second: {header} {seq(bases)}")
    for key in kc_apart[:shown]:
        (a_header, bases), (b_header, _) = a_found[key], b_found[key]
        print(f"  KC apart: {a_header} | {b_header} | {seq(bases)}")
    same = not (only_a or only_b or kc_apart or km_apart or a_twice or b_twice)
    print("EQUAL" if same else "DIFFERENT")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
