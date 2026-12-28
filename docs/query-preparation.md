# Prepared queries and structural pruning

## Preparing a structural source search

Represent the query top down. An anchor is a qualified concept ID. An internal
node contains child patterns. For instance `(A, (B, C), (D, E))` has three
children at its root. The two inner groups each need a graph node below the
outer match that witnesses their own children. Child paths can have different
lengths.

Prepare the meaning of the query from the text and disambiguating context,
then use `lookup_search_terms` to resolve the required concept anchors.
Preserve the full qualified IDs. Choose a `node_type` or a typed `branches`
condition when the search calls for a particular kind of node, relationship,
direction or role. Keep synonyms in the existing graph. Each matching route can follow one explicit synonym
link between structural steps.

`get_source_results` evaluates the complete tree and returns the exact
published source text and the distinct landing IDs that justify each root.
The full input and pagination contract is in [N2 bulk source API](bulk-api.md#match-a-search-tree).

## Context for relationship roles

A shared concept does not by itself supply a common assertion context.
An `all` group with causal composition roles checks for a shared review scope
and published evidence root. Edges contributed independently stay independent.
The source child order can express a positional fact. A semantic role needs
a typed relationship that represents it.
