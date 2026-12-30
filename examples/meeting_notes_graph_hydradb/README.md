# Meeting notes to a HydraDB graph

Same pipeline as [`examples/meeting_notes_graph_neo4j`](../meeting_notes_graph_neo4j): Google Drive notes, LLM extraction, in-process entity resolution, then Person / Meeting / Task nodes and ATTENDED / DECIDED / ASSIGNED_TO relationships.

The graph goes to HydraDB instead of Neo4j. Entity-resolution embeddings stay in this process (sentence-transformers). HydraDB has no vector index, so nothing in the graph is a vector.

HydraDB's node `id` is an integer the connector derives from the label and the primary key. `Person.name` and `Task.description` are stored under those names. `Meeting.id` is stored as `coco_pk`, because the column is named `id`.

```bash
cp .env.example .env   # fill in the LLM key and the Drive credentials
pip install -e .
cocoindex update main
```

A local HydraDB for the Bolt settings in `.env.example` is the Docker block in the HydraDB connector doc (`docs/src/content/docs/connectors/hydradb.mdx`). This example was not run end to end here: it needs an LLM key and a Google Drive folder.
