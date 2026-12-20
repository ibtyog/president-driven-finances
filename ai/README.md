# AI Layer (`ai/`)

Classifies Truth Social posts from `silver_truth_social_posts.parquet` with [Laya](https://huggingface.co/convaiinnovations/laya)
(topic + market sentiment in one forward pass) and stores the result in versioned Parquet files.
Only `Text_Only` and `Media_And_Text` posts are classified; non-text posts are handled downstream.

## Laya version

| Item | Value | Pinned in |
| --- | --- | --- |
| Python package | `laya==0.6.0` | `pyproject.toml` (`ai` extra) |
| Model repo | `convaiinnovations/laya` | `ai/registry.py` (`laya_base_v1`) |
| Model revision | `ed6524f5ce8961e6b8dbd25004fa9b8ac8e80ec5` | `ai/registry.py` (`laya_base_v1`) |
| License | Apache-2.0 | - |
| Prompt schema | `v1` | `ai/registry.py` (`PROMPT_SCHEMA_VERSION`) |

**Bumping:** a new package, revision or prompt changes predictions, so it is a new model version. Add a new spec to
`ai/registry.py` (e.g. `laya_base_v2`), update the pin in `pyproject.toml` and run `uv lock`, then set
`AI_MODEL_VERSION` to the new name. Never overwrite the files of an existing version; the old predictions stay valid for comparison
(`uv run ai compare laya_base_v1 laya_base_v2`). Each version's `metadata.json` records what produced it.

## Usage

```bash
uv sync --extra ai
uv run ai classify                          # AI_MODEL_VERSION, only posts without a prediction
uv run ai classify --model laya_ft_v1       # another version
uv run ai classify --first-in-slot-only     # only the first post of each slot
uv run ai compare laya_base_v1 laya_ft_v1   # agreement per task + label counts on shared posts
```

`uv sync --extra ai` installs the right `torch` for the machine: MPS on a Mac, CUDA on Windows and Linux. CUDA 13
needs an up-to-date NVIDIA driver and a GTX 16xx / RTX card or newer; without a usable GPU Laya falls back to CPU. The log line `Laya ... running on ...` shows the device in use.

The first run downloads the pinned model from Hugging Face. Expect ~45 minutes for the full backfill on a laptop;
progress is logged per chunk of 512 posts and every finished chunk is saved, so an interrupted run resumes where it stopped.

## Storage

```text
data/ai/
  models/                      # local fine-tuned checkpoints (gitignored with data/)
  classifications/<model_version>/
    predictions.parquet        # one row per post
    metadata.json              # model id/path, revision, laya version, prompt schema, max_length, temperature, rows, updated_at_utc
```

`predictions.parquet` columns: `truth_post_id`, `content_hash` (sha256 of `content_clean`, audit only), `model_version`,
`topic_pred`, `topic_confidence`, `topic_probs_json`, `sentiment_pred`, `sentiment_confidence`, `sentiment_probs_json`,
`min_confidence`, `classified_at_utc`. Confidence is Laya's `answer_confidence` (probability of the chosen class).
Confidence tiers are computed downstream in Gold SQL.

### One prediction per post, ever

Posts are skipped by `truth_post_id` only. An edited post is **not** re-predicted: the study measures the price reaction
to the post as published. To re-classify everything, use a new model version.

## Configuration (`AI_*`, see `.env.example`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `AI_DATA_DIR` | `./data/ai` | Root of models and classifications |
| `SILVER_URI` | `./data/silver` | Where Silver Parquet is read from |
| `AI_MODEL_VERSION` | `laya_base_v1` | Version to classify with / read in Gold |
| `AI_MODEL_PATH` | empty | Optional checkpoint path override for `laya_ft_v1` |
| `AI_DEVICE` | `auto` | `auto` picks CUDA, then Apple MPS, then CPU; or force `cuda`, `mps`, `cpu` |
| `AI_BATCH_SIZE` | `32` | Posts per forward pass |
| `AI_MAX_LENGTH` | `1024` | Token limit, always passed to Laya (its own default of 512 truncates silently) |
| `AI_AUTO_INFER` | `true` | Dagster asset runs inference; `false` only validates |

## Dagster

Asset `ai_post_classifications` (group `ai`) runs after `silver_quality_gate` and before the Gold assets. It is part of `full_pipeline_job`
and `ai_and_gold_job` (not of `silver_only_job` / `gold_only_job`). Re-running with nothing new is a no-op that never loads the model.

**First full run:** `full_pipeline_job` classifies the whole backlog of posts, which takes a long time on a laptop. Run the backfill first
(`uv run ai classify`, or copy a precomputed `predictions.parquet`) and only then turn on the hourly `pipeline_schedule`.

With `AI_AUTO_INFER=false` (small CPU/RAM machines using a `predictions.parquet` computed elsewhere, e.g. Colab) nothing
imports `torch`/`laya`: the asset checks that the file exists and matches the schema, and reports the number of
unclassified posts as metadata.

## Laya in Docker

**Today:** the `dagster` service runs *without* Laya. The image is built without the `ai` extra and `docker-compose.yml` sets `AI_AUTO_INFER: "false"`,
so `ai_post_classifications` only validates the precomputed `./data/ai/classifications/<AI_MODEL_VERSION>/predictions.parquet` from the mounted `./data`
(and fails with a clear message when the file is missing). Produce the file on the host (`uv run ai classify`) or elsewhere (e.g. Colab).

**To run Laya inside the container** (not tested):

1. Add `--extra ai` to both `uv sync` lines in `etl/Dockerfile` (the image grows by several GB).
2. Do not bake the model weights into the image. Set `HF_HOME=/app/data/hf-cache` for the service, so the pinned model is downloaded once to the mounted volume.
   A fine-tuned checkpoint also lives in the volume (`data/ai/models/`, or `AI_MODEL_PATH`). The image then holds only code and libraries, and a model change needs no rebuild.
3. Set `AI_AUTO_INFER: "true"` for the service.
4. GPU: install the NVIDIA Container Toolkit on the host and add `gpus: all` to the service. Docker on a Mac has no MPS, so there it runs on CPU.

## Fine-tuned model (`laya_ft_v1`)

Place the checkpoint in `data/ai/models/laya_ft_v1/` (or set `AI_MODEL_PATH`), then run `uv run ai classify --model laya_ft_v1`
and switch with `AI_MODEL_VERSION=laya_ft_v1`. Base predictions stay untouched. Training itself is out of scope here.
