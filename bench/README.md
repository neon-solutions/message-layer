# Benchmarks

## Search

`pnpm bench:search` measures `GET /v1/search` on [LongMemEval-S](https://huggingface.co/datasets/xiaowu0162/longmemeval-cleaned), a public set of questions about long chat histories. Each question becomes an org, each of its about 50 conversations a public channel, and each of its about 500 turns a message. The dataset names the messages and conversations that hold the answer, so scoring needs no model.

```bash
pnpm bench:search                                  # PGlite, keyword search
pnpm bench:search --questions 120                  # more questions, the same number of each type

export BENCH_DATABASE_URL=...                      # an empty Neon database
pnpm bench:search --index lakebase

export NEON_AI_GATEWAY_BASE_URL=... NEON_AI_GATEWAY_TOKEN=...
pnpm bench:search --index lakebase --embeddings    # hybrid search
```

The first run downloads the dataset (277 MB) to `bench/.data/`. Loaded messages and their vectors stay in the database, so another run on it only searches. Embedding 60 questions takes about 8 million tokens.

| Metric | What it says |
| --- | --- |
| message any@10 | How often a message with the answer is in the first 10 hits |
| message ndcg@10 | The same, and how far up all of them are |
| session all@10 | How often every conversation that the answer needs is in the first 10 conversations |

### Results

December 2026, 60 questions, 32,270 documents. Hybrid search uses `qwen3-embedding-0-6b` with 1024 dimensions.

| Search | message any@10 | message ndcg@10 | session all@5 | session all@10 | session ndcg@10 |
| --- | --- | --- | --- | --- | --- |
| `postgresSearch()`, PGlite | 0.850 | 0.698 | 0.867 | 0.917 | 0.894 |
| `lakebaseSearch()`, Neon | 0.833 | 0.668 | 0.883 | 0.917 | 0.878 |
| `lakebaseSearch({ embedder })`, Neon | 0.917 | 0.734 | 0.950 | 0.983 | 0.936 |

The search of version 0.5 and `postgresSearch()` on 120 questions, 64,939 documents, PGlite on an Apple laptop:

| Search | message any@10 | message ndcg@10 | session all@10 | Indexing | p50 | p95 |
| --- | --- | --- | --- | --- | --- | --- |
| 0.5 | 0.683 | 0.419 | 0.808 | 46.6 s | 124 ms | 170 ms |
| `postgresSearch()` | 0.883 | 0.702 | 0.917 | 14.4 s | 31 ms | 40 ms |

The latency that the benchmark prints includes the way to the database and to the embedding provider. On Neon, the keyword and the vector query of a 500-message org take 3 to 4 ms each in the database. Over all 32,000 documents they take 25 to 55 ms and 3 to 12 ms.

## Memory

`pnpm bench:memory` loads the same questions, waits until the memory plugin has read every message, and measures `GET /v1/memory/search`.

```bash
pnpm bench:memory                                  # sentenceMemory(), PGlite, keyword search
pnpm bench:memory --index lakebase --embeddings    # hybrid search, with the variables from above
pnpm bench:memory --engine mastra --questions 30   # mastraMemory(), with --model gpt-5-4-mini
pnpm bench:memory --answers                        # also asks the model each question
```

The metrics by session are the ones of search. `answered` is how often the model answers right from the best memories that fit into `--context` characters, 4,000 by default. The same model compares its answer with the one in the dataset.

### Results

The memory of version 0.5 and `sentenceMemory()` with `postgresSearch()`, 60 questions, 29,321 messages, PGlite on an Apple laptop:

| Memory | session all@5 | session all@10 | session ndcg@10 | Reading all messages | p50 | p95 |
| --- | --- | --- | --- | --- | --- | --- |
| 0.5 | 0.717 | 0.767 | 0.713 | 115 s | 85 ms | 112 ms |
| `sentenceMemory()` | 0.817 | 0.917 | 0.826 | 57 s | 36 ms | 58 ms |

Both engines with `lakebaseSearch({ embedder })` on Neon, 30 questions, 14,609 messages, `gpt-5-4-mini`:

| Engine | session all@5 | session all@10 | session ndcg@10 | answered | Memories |
| --- | --- | --- | --- | --- | --- |
| `sentenceMemory()` | 0.933 | 1.000 | 0.957 | 0.733 (22) | 123,323 |
| `mastraMemory()` | 0.900 | 0.967 | 0.917 | 0.867 (26) | 9,569 |

Three of the four questions between them are about preferences, where `mastraMemory()` answers 4 of 5 and `sentenceMemory()` 1 of 5. 30 questions are too few to say that one engine is better.
