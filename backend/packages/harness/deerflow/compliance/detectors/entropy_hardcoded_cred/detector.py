from __future__ import annotations

import re
from collections.abc import Sequence

from deerflow.compliance.contract import DetectContext, DetectionHit, DetectionUnit, RiskLocation
from deerflow.compliance.detectors.delivered_rules.adapter import DeliveredRulesDetector
from deerflow.compliance.linear_semantic import load_linear_model
from deerflow.compliance.detectors.delivered_rules.vendor.hardcoded_cred import (
    HardcodedCredDetector as DeliveryHardcodedCredDetector,
)

EXTRA_HARDCODED_CRED_RES = (
    # Python typed attribute / variable assignments: api_key: str = "sk-..."
    re.compile(
        r"(?i)\b(?:api_key|secret_key|access_key|signing_key|jwt_secret|auth_token|password|admin_password|db_password)\s*:\s*str\s*=\s*['\"]([^'\"\s]{10,})['\"]"
    ),
    # camelCase signing/secret/api key assignments (Go/JS/TS/Java): const reportSigningKey = "..."
    re.compile(
        r"\b(?:[a-z][A-Za-z0-9]*(?:SigningKey|SecretKey|ApiKey|AccessKey|AuthToken|AdminPassword|DbPassword|SharedKey|ClientSecret|PrivateKey|MasterKey|EncryptionKey)|sharedKey|clientSecret|privateKey|masterKey|encryptionKey|signingKey|secretKey|apiKey|accessKey|authToken)\s*[:=]\s*['\"]([^'\"\s]{10,})['\"]"
    ),
    # Node Buffer.from('...Key/Secret/Pass...') assigned to KEY/SECRET
    re.compile(
        r"(?i)\b(?:KEY|AES_KEY|SECRET|SECRET_KEY|SIGNING_KEY)\s*=\s*Buffer\.from\(\s*['\"]([^'\"\s]{12,})['\"]"
    ),
    # JSON config literals: "admin_password": "CityGov_..."
    re.compile(
        r"(?i)\"(?:admin_password|db_password|root_password|client_secret|signing_key|private_key_passphrase)\"\s*:\s*\"([^\"\s]{8,})\""
    ),
    # PHP curl hardcoded proxy/user credentials: CURLOPT_PROXYUSERPWD / CURLOPT_USERPWD
    re.compile(
        r"(?i)CURLOPT_(?:PROXY)?USERPWD\s*,\s*['\"]([^'\"\s:]+:[^'\"\s]{6,})['\"]"
    ),
)

CRED_PLACEHOLDER_RE = re.compile(
    r"(?i)(?:changeme|your[_-]|placeholder|example|dummy|replace[_-]|<[^>]+>|\$\{|os\.getenv|process\.env|xxx{2,}|\*\*\*)"
)


class EntropyHardcodedCredDetector(DeliveredRulesDetector):
    detector_id = "entropy_hardcoded_cred"
    violation_type = "hardcoded_cred"
    delivery_detector_class = DeliveryHardcodedCredDetector

    def detect(
        self,
        unit: DetectionUnit,
        ctx: DetectContext,
    ) -> Sequence[DetectionHit]:
        hits = list(super().detect(unit, ctx))
        if hits:
            return hits

        pairs: list[tuple[str, str]] = []
        for item in unit.field_items:
            if isinstance(item.value, str) and item.value.strip():
                pairs.append((item.path, item.value))
        for item in unit.text_items:
            if item.text and item.text.strip():
                pairs.append((item.source or "content", item.text))

        locs: list[RiskLocation] = []
        for path, text in pairs:
            for pattern in EXTRA_HARDCODED_CRED_RES:
                for m in pattern.finditer(text):
                    secret_val = m.group(1)
                    if CRED_PLACEHOLDER_RE.search(secret_val):
                        continue
                    locs.append(
                        RiskLocation(
                            kind="field_path",
                            locator=path,
                            text=m.group(0)[:80],
                            entity_type="hardcoded_credential_literal",
                        )
                    )
                    break
                if locs:
                    break
        if locs:
            return (
                DetectionHit(
                    detector_id=self.detector_id,
                    violation_type=self.violation_type,
                    confidence=0.95,
                    severity="high",
                    risk_locations=tuple(locs[:8]),
                    reason_code="hardcoded-typed-or-config-secret",
                    evidence={"rule_id": "hardcoded-typed-or-config-secret", "data_type": unit.data_type},
                    basis=(),
                ),
            )
        backstop_path = self._params.get("linear_backstop_path")
        if backstop_path and unit.data_type == "program_code":
            try:
                linear = load_linear_model(str(backstop_path))
            except FileNotFoundError:
                return ()
            min_prob = float(self._params.get("linear_backstop_min_prob", 0.65))
            best_label, best_prob, probs = linear.predict_unit(unit)
            if best_label == "hardcoded_cred" and best_prob >= min_prob and (best_prob - float(probs.get("none", 0.0))) >= 0.20:
                return (
                    DetectionHit(
                        detector_id=self.detector_id,
                        violation_type=self.violation_type,
                        confidence=round(float(best_prob), 4),
                        severity="high",
                        risk_locations=(),
                        reason_code="linear_semantic_hardcoded_cred",
                        evidence={"linear_prob": round(float(best_prob), 4), "data_type": unit.data_type},
                        basis=(),
                    ),
                )
        return ()


__all__ = ["EntropyHardcodedCredDetector"]
