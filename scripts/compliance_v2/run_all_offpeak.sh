#!/usr/bin/env bash
set -euo pipefail

cd /home/huangxiao/City_brain/imiss-deer-flow-compliance-merge
LOG="合规检测/合规评测5000增量批次/run.log"
echo "=== [$(date '+%F %T %z')] Starting Scheme B off-peak pipeline ===" | tee -a "$LOG"

# 1. Full Scheme B generation (idempotent/resumable)
python3 scripts/compliance_v2/02_generate_llm_batch.py --workers 6 --batch-size 5 2>&1 | tee -a "$LOG"

# Fill any missing sample_ids (up to 2 refill passes)
for pass in 1 2; do
  python3 - <<'PY'
import json
from pathlib import Path
root = Path("合规检测/合规评测5000增量批次")
all_ids = {json.loads(l)["sample_id"] for l in (root / "task_specs_2828.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()}
gen_p = root / "drafts/generated_all.jsonl"
done_ids = {json.loads(l)["sample_id"] for l in gen_p.read_text(encoding="utf-8").splitlines() if l.strip()} if gen_p.is_file() else set()
missing = sorted(all_ids - done_ids)
print(f"Missing after pass: {len(missing)}")
(root / "drafts/missing_ids.json").write_text(json.dumps({sid: "首次生成遗漏，请补齐生成" for sid in missing}, ensure_ascii=False, indent=2), encoding="utf-8")
PY
  if python3 -c 'import json; d=json.load(open("合规检测/合规评测5000增量批次/drafts/missing_ids.json")); raise SystemExit(0 if d else 1)'; then
    echo "=== Refill pass $pass ===" | tee -a "$LOG"
    python3 scripts/compliance_v2/02_generate_llm_batch.py --only-ids "合规检测/合规评测5000增量批次/drafts/missing_ids.json" --workers 4 --batch-size 5 2>&1 | tee -a "$LOG"
  else
    break
  fi
done

# 2. Independent LLM QA review (10 items/batch)
python3 scripts/compliance_v2/03_review_llm_batch.py --workers 6 --batch-size 10 2>&1 | tee -a "$LOG"

# 3. Targeted regen of rejected items + re-review (1 round)
if python3 -c 'import json; d=json.load(open("合规检测/合规评测5000增量批次/reviewed/rejected_for_regen.json")); print("Rejected to regen:", len(d)); raise SystemExit(0 if d else 1)'; then
  python3 scripts/compliance_v2/02_generate_llm_batch.py --only-ids "合规检测/合规评测5000增量批次/reviewed/rejected_for_regen.json" --workers 4 --batch-size 5 2>&1 | tee -a "$LOG"
  python3 scripts/compliance_v2/03_review_llm_batch.py --force-ids "合规检测/合规评测5000增量批次/reviewed/rejected_for_regen.json" --workers 4 --batch-size 10 2>&1 | tee -a "$LOG"
fi

# 4. 5-gate validation (1 regen pass for any dedup/meta-word issues)
python3 scripts/compliance_v2/04_validate_and_finalize.py --skip-eval 2>&1 | tee -a "$LOG"
if python3 -c 'import json; d=json.load(open("合规检测/合规评测5000增量批次/reviewed/validation_regen.json")); print("Validation regen:", len(d)); raise SystemExit(0 if d else 1)'; then
  python3 scripts/compliance_v2/02_generate_llm_batch.py --only-ids "合规检测/合规评测5000增量批次/reviewed/validation_regen.json" --workers 4 --batch-size 5 2>&1 | tee -a "$LOG"
  python3 scripts/compliance_v2/03_review_llm_batch.py --force-ids "合规检测/合规评测5000增量批次/reviewed/validation_regen.json" --workers 4 --batch-size 10 2>&1 | tee -a "$LOG"
fi

# 5. Final validation, merge 5,000 unified dataset, and run ComplianceEngine eval
python3 scripts/compliance_v2/04_validate_and_finalize.py 2>&1 | tee -a "$LOG"
echo "=== [$(date '+%F %T %z')] Pipeline finished ===" | tee -a "$LOG"
