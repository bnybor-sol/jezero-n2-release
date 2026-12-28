#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Prepare the versioned, offline N2 artifact from Open English WordNet 2025."""
import argparse
import gzip
import hashlib
import itertools
import tempfile
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

RELEASE = "https://github.com/globalwordnet/english-wordnet/releases/tag/2025-edition"
XML_URL = "https://en-word.net/static/english-wordnet-2025.xml.gz"
XML_SHA256 = "9ca6d1dcb75f822fdd66617f7d9da48142ace38dd544d6ad5e2feca1674ad3fe"
LICENSE_URL = "https://raw.githubusercontent.com/globalwordnet/english-wordnet/2025-edition/WNDB_License.txt"
LICENSE_SHA256 = "df30ec18fbabcdaf031b79ea026d3e6b959010cffe6dd7be9ac137822175b904"


def verified_input(path, url, expected):
    if path is None:
        with urllib.request.urlopen(url, timeout=60) as source:
            data = source.read()
    else:
        data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f"SHA-256 changed for {url}")
    return data


def lexical_pairs(document):
    lexicon = document.find("Lexicon")
    if (lexicon is None or lexicon.get("id") != "oewn"
            or lexicon.get("version") != "2025" or lexicon.get("language") != "en"):
        raise ValueError("Expected the English 2025 Open English WordNet lexicon")
    synsets = defaultdict(set)
    lemmas = {}
    opposites = []
    for entry in lexicon.findall("LexicalEntry"):
        term = entry.find("Lemma").attrib["writtenForm"]
        if any(ch in term for ch in "\t\r\n"):
            raise ValueError("A lemma contains a TSV delimiter")
        for sense in entry.findall("Sense"):
            sense_id = sense.attrib["id"]
            lemmas[sense_id] = term
            synsets[sense.attrib["synset"]].add(term)
            opposites.extend((term, relation.attrib["target"])
                             for relation in sense.findall("SenseRelation")
                             if relation.get("relType") == "antonym")
    synonyms = {(left, right) for terms in synsets.values()
                for left, right in itertools.permutations(terms, 2)}
    antonyms = {(term, lemmas[target]) for term, target in opposites if term != lemmas[target]}
    if not synonyms or not antonyms:
        raise ValueError("Release did not contain both lexical relations")
    return synonyms, antonyms


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--xml", type=Path, help="Use an already downloaded 2025 XML archive")
    parser.add_argument("--wordnet-license", type=Path, help="Use the release's original WordNet license file")
    args = parser.parse_args()
    xml = verified_input(args.xml, XML_URL, XML_SHA256)
    license_text = verified_input(args.wordnet_license, LICENSE_URL, LICENSE_SHA256).decode("utf-8")
    synonyms, antonyms = lexical_pairs(ET.fromstring(gzip.decompress(xml)))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n",
                                     dir=args.output.parent, delete_on_close=False) as out:
        out.write("# n2-thesaurus-v1\tOpen English WordNet 2025\n")
        out.write(f"# Source: {RELEASE}\n# Source XML SHA-256: {XML_SHA256}\n")
        out.write("# Adapted by extracting same-synset lemma pairs and explicit sense antonyms.\n")
        out.write("# Open English WordNet Team, CC BY 4.0, https://creativecommons.org/licenses/by/4.0/\n")
        for line in license_text.splitlines():
            out.write(f"# {line}\n")
        for relation, pairs in (("synonym", synonyms), ("antonym", antonyms)):
            for left, right in sorted(pairs):
                out.write(f"{relation}\t{left}\t{right}\n")
        out.flush()
        Path(out.name).chmod(0o644)
        Path(out.name).replace(args.output)
    print(f"{args.output}: {len(synonyms)} synonym pairs, {len(antonyms)} antonym pairs")


if __name__ == "__main__":
    main()
