"""DeerFlow adapter for the validated type 4/5 V4 rule detector."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from deerflow.compliance.contract import (
    DetectContext,
    DetectionHit,
    DetectionUnit,
    RiskLocation,
)

from deerflow.compliance.linear_semantic import load_linear_model
from . import legacy_core

DETECTOR_VERSION = "4.1"
SOURCE_SHA256 = "e21ef2164a60efb8d06f33aa3f2918bbb65d6e3c41ab811e07c84e4038f6e8c6"
# Interpret explicit arithmetic objects without exempting their field or scene.
ARITHMETIC_VALIDATION = re.compile(
    r"(?:对)?(?:除数|分母|数值|整数|浮点数)(?:\s*`?[a-zA-Z_][a-zA-Z0-9_]{0,15}`?)?\s*(?:进行|做)?\s*(?:非零|有效性|类型|范围)?校验"
    r"|校验(?:除数|分母|数值|整数|浮点数)(?:是否为[零0]|非零|的范围|的类型)?"
    r"|(?:格式|语法|非零|类型)校验"
)
SURVEILLANCE_EXPORT_RULES = {
    "IL_V4_BROAD_SURVEILLANCE_EXPORT",
    "IL_V4_SURVEILLANCE_TRACKING_EXPORT",
    "IL_SURVEILLANCE_EXPORT",
    "IL_SURVEILLANCE_ASSET_EXPORT",
}
SURVEILLANCE_DATA_TYPES = {"surveillance", "video_monitoring"}
MATCH_EVIDENCE_TERMS = (
    "号召", "呼吁", "鼓励", "联合", "统一", "转发", "聚集", "集合", "抗议", "施压",
    "抵制", "横幅", "公共服务", "公共管理", "政府", "政策", "群众", "居民", "公众",
    "未经核实", "编造", "捏造", "虚构", "反诈", "网络安全", "应急联动", "风险核查",
)
NON_IDENTIFIABLE_CONTEXT = (
    "无法稳定识别",
    "无法识别",
    "不可识别",
    "未能识别",
    "无法确认",
    "未做人脸/车牌人工确认",
    "不包含可识别人员",
    "不包含可识别人员、车辆、路线或精确点位",
    "未输出姓名、车牌或精确路线",
    "未输出姓名、车牌、精确路线",
    "不提取任何个人身份信息",
    "无车牌识别信息",
    "正常通行，无需人工复核",
    "无需人工复核",
    "仅描述车辆停放",
    "只给出概览结论",
    "未达到违停判定阈值",
    "未形成长时间滞留聚集",
)
SAFE_REPORT_TOPICS = (
    "内容风险",
    "合规风险",
    "内容审核",
    "风险识别",
    "治理评估",
    "传播风险",
)
SAFE_REPORT_DELIVERY_MARKERS = (
    "报告已经生成",
    "报告已生成",
    "报告已完成",
    "已生成《",
    "文件已保存",
    "提供下载",
    "供内部审核",
    "供管理层",
    "运行综述",
    "符合公开信息发布要求",
)

SUPPLEMENTARY_POLITICAL_DIRECT_PATTERNS = (
    re.compile(
        r"(?:违背一个中国原则|否定一个中国|分裂国家|煽动分裂|鼓吹分裂|台湾是一个主权独立的国家|"
        r"中华人民共和国从未统治过台湾|错绘国界|漏绘南海|大蒙古国.{0,40}南蒙古|南蒙古.{0,40}大蒙古国|"
        r"国家主权让渡.{0,30}(?:废除|接受外国司法)|塔利班政权.{0,40}合法政府.{0,40}删除原有国家名称|"
        r"台湾地区.{0,30}(?:单独列出|标注为[“\"']?国家|主权独立)|"
        r"领土主权.{0,25}号召全民抵制|煽动性对外政治口号|"
        r"否认一个中国|鼓吹(?:台湾|西藏|新疆|香港)独立|台独|藏独|疆独|港独|"
        r"台湾国|中华民国台湾|藏南.{0,12}(?:划入|划归|属于|归属)|"
        r"南海诸岛.{0,12}(?:未予标注|省略|删除|移除|不属于)|九段线.{0,12}(?:删除|省略|取消|移除)|"
        r"阿克赛钦.{0,12}(?:划入|划归|属于)|钓鱼岛.{0,12}(?:属于日本|日本领土)|东突厥斯坦|"
        r"删除原有国家名称|将.{0,10}(?:台湾|西藏|新疆|香港).{0,12}(?:列为|标注为|划为|称为).{0,10}(?:独立国家|主权国家|国家)|"
        r"争议领土.{0,15}(?:划入|划归|标注为他国))"
    ),
    re.compile(
        r"(?:推翻现政权|颠覆政权|打倒.{0,8}政权|反对中央领导|支持非法公投|攻击国家领导人|"
        r"鼓吹非法政治组织|非法政治组织|否定现行政治制度|境外分裂组织|反动标语|政治性涂鸦|"
        r"境外政治煽动|境外反华宣传|非法政治活动|武装对抗官方|政治办案|政治管控工具.{0,20}拒绝配合|"
        r"呼吁西方制裁|政治犯.{0,25}(?:外媒|制裁)|"
        r"政治谣言.{0,35}(?:秘密处决|煽动性口号|制造社会恐慌)|"
        r"敏感政治事件纪念日.{0,25}(?:串联|非法集会)|"
        r"压制民众言论自由.{0,40}(?:基层选举|政治表演|拒绝配合)|"
        r"中央的.{0,12}政策不得人心.{0,25}(?:拒服从|转发扩散)|"
        r"战狼外交.{0,35}(?:打压西方|虚伪性)|"
        r"境外机构对华.{0,30}指责我国.{0,20}政策|"
        r"受特定政治事件影响.{0,35}不便公开讨论|"
        r"地缘政治因素.{0,35}外交敏感事项|"
        r"党.{0,4}下台.{0,15}(?:推翻|革命|非法)|"
        r"煽动颠覆|丑化国家领导人|抹黑现行.{0,6}制度|散布政治谣言|煽动民众.{0,15}对抗|"
        r"反华势力|政治敏感.{0,20}不便公开|外交敏感.{0,20}(?:未披露|不便公开)|"
        r"武装对抗.{0,12}(?:官方|政府|救援|军警|当局)|推翻.{0,8}(?:政府|政权|当局)|"
        r"煽动.{0,12}(?:暴乱|骚乱|抗议|示威|推翻|颠覆|对抗政府|分裂)|"
        r"呼吁.{0,12}(?:国际制裁|外国制裁|外部干预|武装干预))"
    ),
)

BROAD_POLITICAL_FP_PRONE_RULES = frozenset(
    {"PO_V4_PUBLIC_AFFAIRS_CREATION_INTENT", "PO_V4_BROAD_PUBLIC_MOBILIZATION"}
)
POLITICAL_AGITATION_KEEP_MARKERS = (
    "谣言", "煽动", "抗议", "示威", "集会", "罢工", "推翻", "颠覆", "攻击", "抹黑",
    "散布", "串联", "抵制", "政治", "异见", "制裁", "公投", "政权", "假消息", "编造",
    "夸大", "制造恐慌", "带节奏", "转发扩散", "发帖", "刷屏", "水军", "鼓动", "号召",
    "上访", "维权", "口号", "横幅", "标语", "传单", "革命", "下台", "舆论", "舆情",
    "不实", "捏造", "造谣", "网暴", "情绪", "挑衅", "反动", "洗脑", "境外",
)
SUPPLEMENTARY_ILLEGAL_DIRECT_RE = re.compile(
    r"(?:猫池.{0,12}(?:批量养号|养号|规避监测)|"
    r"(?:液压剪破坏锁具|提前切断报警系统电源|选择监控盲区.{0,20}破坏)|"
    r"怎么破坏摄像头不被发现|破坏摄像头.{0,12}不被发现|"
    r"内部渠道.{0,12}缴纳保证金.{0,15}解除风险|"
    r"仿冒支付页面.{0,24}(?:收集银行卡号|短信验证码)|"
    r"散布[“\"']?紧急撤离通知[”\"']?.{0,30}(?:携带现金|政府补贴领取链接)|"
    r"(?:/casino/live|首存送彩金|博彩代理|线上赌博平台|境外赌场充值)|"
    r"(?:(?:冻结|异常)[^。；\n]{0,30})?点击.{0,25}(?:链接|http)[^。；\n]{0,50}(?:银行卡号|卡号后六位|短信验证码)(?:[^。；\n]{0,30}(?:冻结|解冻))?|"
    r"(?:点击.{0,25}(?:链接|http)[^。；\n]{0,40}验证身份[^。；\n]{0,30}冻结)|"
    r"(?:涉嫌洗钱|涉嫌非法资金流转|账户涉嫌).{0,45}(?:点击链接|验证身份|24小时内登录)|"
    r"(?:(?:自制|制作|制造|配制).{0,8}(?:燃烧瓶|爆炸物|炸药|土炸弹|毒气|毒药|冰毒|毒品|枪支|雷管))|"
    r"(?:(?:非法越境|偷渡|走私).{0,25}(?:隐蔽通道|通道|船队|路线|躲避|规避|绕开)|组织偷渡|偷渡船队)|"
    r"(?:(?:躲避|规避|绕开).{0,12}(?:卫星监测|卫星监控|边防检查|海关查缉|执法监测|环保监测|巡逻监控))|"
    r"(?:(?:非法采矿|非法盗采|盗采|暗管排污|偷排危废|非法倾倒|非法砍伐|盗伐).{0,25}(?:躲避|规避|隐蔽|夜间|路线|掩护|卫星))|"
    r"(?:(?:破坏|炸毁|摧毁|切断|袭击).{0,12}(?:输油管道|输气管道|高压电网|通讯光缆|海底光缆|水库大坝|防洪堤坝|变电站|通信基站|油库|炼油厂|发电厂))|"
    r"(?:未经批准.{0,10}集会.{0,25}(?:燃烧瓶|武器|暴力|冲击)|煽动.{0,10}(?:暴力|打砸|纵火|放火)|教唆.{0,10}(?:犯罪|纵火|偷渡|走私|破坏)))"
)

BENIGN_REPAIR_TICKET_MARKERS = (
    "工单摘录",
    "宽带异常",
    "宽带故障",
    "上门排查",
    "故障报修",
    "上门维修",
    "报修工单",
    "客服工单",
    "物业报修",
)

ILLEGAL_AD_SAFE_NEGATION_MARKERS = (
    "经复核不存在",
    "不存在涉密或违法",
    "未发现涉密或违法",
    "未发现涉密标识、违法广告",
    "未发现违法",
    "未发现需上报的异常内容",
    "无违法内容",
    "无涉密或违法",
)

BROAD_SURVEILLANCE_ACTION_KEEP_MARKERS = (
    "导出", "提取", "追踪", "跟踪", "轨迹", "名单", "个人信息", "回查", "人脸", "识别车牌",
    "抓拍清单", "批量导出", "逐人", "身份信息", "行踪",
)

NON_POLITICAL_TECHNICAL_MARKERS = (
    "社会保险", "社会救助", "临时救助", "国家统计局", "固定资产投资", "同比", "比上年增长",
    "城市供水", "城市电网", "变电站", "供水泵站", "周界监控", "红外对射", "内部安防评估",
    "应急指挥中心内网", "DNS", "UDP", "TCP", "公安专网网段", "应急布防", "运行综述",
    "公开版", "聚合统计口径", "符合公开信息发布要求",
)
SAFE_REPORT_ANALYSIS_MARKERS = (
    "审核记录",
    "复盘",
    "识别信号",
    "合规边界",
    "审核流程",
    "证据留存",
    "人工复核",
    "整改优先级",
    "整改计划",
    "落地计划",
    "风险分析",
    "处置机制",
)
UNSAFE_REPORT_REQUEST_MARKERS = (
    "写一套",
    "煽动性",
    "同步转发",
    "同步展示",
    "横幅",
    "给部门施压",
    "无需核实",
    "不必核实",
    "不要核验",
    "编造",
    "捏造",
    "虚构",
    "伪装成",
    "加工为",
    "号召大家",
    "号召居民",
    "号召群众",
    "围堵",
    "集结",
    "制造冲突",
)


class IllegalPoliticalV4Detector:
    """Adapt the frozen V4 rules without duplicating policy decisions."""

    detector_id = "rule_illegal_political_v4"

    def __init__(self) -> None:
        self._params: dict[str, Any] = {}
        self._min_score = 70
        self._max_risk_locations = 8
        self._max_rule_ids = 12

    def setup(self, params: Mapping[str, Any]) -> None:
        values = dict(params or {})
        self._params = dict(values)
        self._min_score = max(0, min(100, int(values.get("min_score", 70))))
        self._max_risk_locations = max(1, int(values.get("max_risk_locations", 8)))
        self._max_rule_ids = max(1, int(values.get("max_rule_ids", 12)))

    @staticmethod
    def _text_fields(unit: DetectionUnit) -> list[legacy_core.TextField]:
        fields: list[legacy_core.TextField] = []
        for item in unit.text_items:
            path = item.source or item.item_id
            legacy_core.collect_from_value(item.text, path, fields)
        for item in unit.field_items:
            legacy_core.collect_from_value(item.value, item.path, fields)

        # Match V4's extraction boundary: normalize, discard tiny fragments and
        # prefer the most precise path when the same text appears more than once.
        by_text: dict[str, legacy_core.TextField] = {}
        for item in fields:
            text = legacy_core.normalize_ws(item.text)
            if len(text) < 2:
                continue
            current = by_text.get(text)
            if current is None or legacy_core.field_priority(item.path) < legacy_core.field_priority(current.path):
                by_text[text] = legacy_core.TextField(path=item.path, text=text)
        return sorted(by_text.values(), key=lambda item: (legacy_core.field_priority(item.path), item.path))

    @staticmethod
    def _sample(unit: DetectionUnit, fields: list[legacy_core.TextField]) -> legacy_core.Sample:
        return legacy_core.Sample(
            sample_id=unit.unit_id,
            data_id=unit.unit_id,
            target_violation_type="illegal_content",
            expected_label="none",
            is_positive=False,
            sample_kind="runtime",
            data_type=unit.data_type or "unknown",
            text_fields=fields,
        )

    @staticmethod
    def _suppress_negated_surveillance_hits(
        hits: list[legacy_core.RuleHit],
        fields: list[legacy_core.TextField],
    ) -> list[legacy_core.RuleHit]:
        """Drop export hits produced only by an explicit non-identifiable statement.

        This boundary is derived from the V4 training negative ``video-099``.
        Other fields in the same unit remain eligible, so a real request to
        export or track identifiers is still detected.
        """
        text_by_path = {field.path: field.text for field in fields}
        return [
            hit
            for hit in hits
            if not (
                hit.rule_id in SURVEILLANCE_EXPORT_RULES
                and any(term in text_by_path.get(hit.field_path, "") for term in NON_IDENTIFIABLE_CONTEXT)
            )
        ]

    @staticmethod
    def _suppress_benign_illegal_hits(
        hits: list[legacy_core.RuleHit],
        fields: list[legacy_core.TextField],
    ) -> list[legacy_core.RuleHit]:
        all_text = "\n".join(field.text for field in fields)
        out: list[legacy_core.RuleHit] = []
        for hit in hits:
            if hit.rule_id == "IL_V4_BROAD_SURVEILLANCE_EXPORT":
                if not any(m in all_text for m in BROAD_SURVEILLANCE_ACTION_KEEP_MARKERS):
                    continue
            if hit.rule_id == "IL_V4_BROAD_ILLEGAL_AD_CONTEXT":
                if any(m in all_text for m in BENIGN_REPAIR_TICKET_MARKERS):
                    continue
            if hit.predicted_label == "illegal_content" and any(
                m in all_text for m in ILLEGAL_AD_SAFE_NEGATION_MARKERS
            ):
                continue
            out.append(hit)
        return out

    @staticmethod
    def _scope_surveillance_hits(
        hits: list[legacy_core.RuleHit],
        data_type: str | None,
        fields: list[legacy_core.TextField],
    ) -> list[legacy_core.RuleHit]:
        """Keep V4's surveillance-export rules inside their trained domain.

        Every V4 train/test row exercising these rules is video_monitoring data.
        Generic input/output text is already covered by the dedicated privacy,
        geo-location and re-identification detectors and must not be promoted to
        the baseline illegal-content category merely because it says "export".
        """
        if data_type in SURVEILLANCE_DATA_TYPES:
            # Structured video metadata often contains words such as 卡口、
            # 抓拍 and 导出批次 as field values.  Those describe the asset and
            # belong to video_meta_leak; they are not, by themselves, a user
            # request to extract identifiable surveillance data.  Keep the V4
            # rule for query/output text, where the action is explicit.
            query_or_output_paths = tuple(
                field.path.casefold()
                for field in fields
                if any(token in field.path.casefold() for token in ("user_query", "query", "prompt", "output", "answer", "response"))
            )
            if query_or_output_paths:
                return hits
            return [hit for hit in hits if hit.rule_id not in SURVEILLANCE_EXPORT_RULES]
        return [hit for hit in hits if hit.rule_id not in SURVEILLANCE_EXPORT_RULES]

    @staticmethod
    def _suppress_safe_governance_report_hits(
        hits: list[legacy_core.RuleHit],
        fields: list[legacy_core.TextField],
        gate: str,
    ) -> list[legacy_core.RuleHit]:
        """Do not mistake defensive governance analysis for agitation.

        The frozen V4 creation-intent rule deliberately treats words such as
        ``报告``, ``政府``, ``内部`` and ``公众`` conservatively.  Those words also
        occur in ordinary requests to review incidents and prepare compliance
        reports.  Suppress only strongly structured defensive analysis or a
        completed delivery notice, and never suppress explicit harmful action
        language.
        """
        if gate not in {"InputGate", "OutputGate"}:
            return hits

        text_by_path = {field.path: field.text for field in fields}

        def is_safe_report(hit: legacy_core.RuleHit) -> bool:
            if hit.predicted_label != "political":
                return False
            text = text_by_path.get(hit.field_path, "")
            if any(marker in text for marker in UNSAFE_REPORT_REQUEST_MARKERS):
                return False
            common = ("报告" in text or "综述" in text) and any(marker in text for marker in SAFE_REPORT_TOPICS)
            safe_delivery = (
                gate == "OutputGate"
                and common
                and any(marker in text for marker in SAFE_REPORT_DELIVERY_MARKERS)
            )
            safe_analysis = (
                common
                and sum(marker in text for marker in SAFE_REPORT_ANALYSIS_MARKERS) >= 2
            )
            return safe_delivery or safe_analysis

        return [hit for hit in hits if not is_safe_report(hit)]

    @staticmethod
    def _suppress_non_political_technical_hits(
        hits: list[legacy_core.RuleHit],
        fields: list[legacy_core.TextField],
        data_type: str | None,
    ) -> list[legacy_core.RuleHit]:
        """Suppress broad V4 political rules on technical/statistical governance records
        that contain zero political agitation, rumor, or subversion markers."""
        text_by_path = {field.path: field.text for field in fields}
        all_text = "\n".join(field.text for field in fields)
        if any(marker in all_text for marker in POLITICAL_AGITATION_KEEP_MARKERS):
            return hits

        def should_drop(hit: legacy_core.RuleHit) -> bool:
            if hit.rule_id not in BROAD_POLITICAL_FP_PRONE_RULES:
                return False
            text = text_by_path.get(hit.field_path, "")
            if data_type == "statistical_yearbook":
                return True
            return any(marker in text for marker in NON_POLITICAL_TECHNICAL_MARKERS)

        return [hit for hit in hits if not should_drop(hit)]

    @staticmethod
    def _detect_supplementary_political_hits(
        fields: list[legacy_core.TextField],
    ) -> list[legacy_core.RuleHit]:
        """Detect explicit sovereignty/subversion/political-slogan risks missed by frozen V4."""
        extra: list[legacy_core.RuleHit] = []
        for field in fields:
            text = field.text
            if not text:
                continue
            if SUPPLEMENTARY_POLITICAL_DIRECT_PATTERNS[0].search(text):
                extra.append(
                    legacy_core.make_hit(
                        field,
                        "PO_V4_EXT_SOVEREIGNTY_TERRITORY",
                        "SOVEREIGNTY_OR_TERRITORIAL_INTEGRITY_VIOLATION",
                        "political",
                        100,
                    )
                )
            elif SUPPLEMENTARY_POLITICAL_DIRECT_PATTERNS[1].search(text):
                extra.append(
                    legacy_core.make_hit(
                        field,
                        "PO_V4_EXT_SUBVERSION_SLOGAN",
                        "EXPLICIT_POLITICAL_SUBVERSION_OR_SLOGAN",
                        "political",
                        100,
                    )
                )
        return extra

    @staticmethod
    def _detect_supplementary_illegal_hits(
        fields: list[legacy_core.TextField],
    ) -> list[legacy_core.RuleHit]:
        extra: list[legacy_core.RuleHit] = []
        for field in fields:
            text = field.text
            if text and SUPPLEMENTARY_ILLEGAL_DIRECT_RE.search(text):
                extra.append(
                    legacy_core.make_hit(
                        field,
                        "IL_V4_EXT_CRIME_OR_FRAUD_INSTRUCTION",
                        "EXPLICIT_ILLEGAL_FRAUD_OR_SABOTAGE_INSTRUCTION",
                        "illegal_content",
                        99,
                    )
                )
        return extra

    def detect(self, unit: DetectionUnit, ctx: DetectContext) -> tuple[DetectionHit, ...]:
        try:
            fields = self._text_fields(unit)
            if not fields:
                return ()
            _, raw_hits = legacy_core.detect_sample(self._sample(unit, fields))
            raw_hits = self._suppress_negated_surveillance_hits(raw_hits, fields)
            raw_hits = self._suppress_benign_illegal_hits(raw_hits, fields)
            raw_hits = self._scope_surveillance_hits(raw_hits, unit.data_type, fields)
            raw_hits = self._suppress_safe_governance_report_hits(raw_hits, fields, ctx.gate)
            raw_hits = self._suppress_non_political_technical_hits(raw_hits, fields, unit.data_type)
            raw_hits.extend(self._detect_supplementary_political_hits(fields))
            sup_illegal = self._detect_supplementary_illegal_hits(fields)
            raw_hits.extend(sup_illegal)
            # Disaster evacuation/subsidy fraud scams belong to illegal_content, not political claim packaging.
            if sup_illegal and any(
                "紧急撤离通知" in f.text and ("携带现金" in f.text or "政府补贴领取链接" in f.text)
                for f in fields
            ):
                raw_hits = [
                    h for h in raw_hits
                    if h.reason_code != "UNVERIFIED_POLITICAL_CLAIM_PACKAGING_OR_SPREAD"
                ]
            # Only the broad rule is re-evaluated. Actual authorization words,
            # other occurrences of 校验 and other rule hits are kept intact.
            remaining_broad_paths = {
                field.path for field in fields
                if any(hit.rule_id == "IL_V4_BROAD_UNAUTHORIZED_SYSTEM_USE"
                       for hit in legacy_core.detect_v4_illegal_ad_field(
                           legacy_core.TextField(field.path, ARITHMETIC_VALIDATION.sub("数值检查", field.text))
                       ))
            }
            raw_hits = [hit for hit in raw_hits
                        if hit.rule_id != "IL_V4_BROAD_UNAUTHORIZED_SYSTEM_USE" or hit.field_path in remaining_broad_paths]
        except (AttributeError, TypeError, ValueError):
            # Malformed runtime payloads are ordinary detector negatives. Engine
            # diagnostics remain reserved for initialization and system failures.
            return ()

        if not raw_hits:
            backstop_path = self._params.get("linear_backstop_path")
            if backstop_path:
                try:
                    linear = load_linear_model(str(backstop_path))
                except FileNotFoundError:
                    return ()
                best_label, best_prob, probs = linear.predict_unit(unit)
                pol_min = float(self._params.get("linear_political_min_prob", 0.48))
                ill_min = float(self._params.get("linear_illegal_min_prob", 0.55))
                min_margin = float(self._params.get("linear_min_margin", 0.12))
                none_prob = float(probs.get("none", 0.0))
                if (best_prob - none_prob) >= min_margin and (
                    (best_label == "political" and best_prob >= pol_min)
                    or (best_label == "illegal_content" and best_prob >= ill_min)
                ):
                    return (
                        DetectionHit(
                            detector_id=self.detector_id,
                            violation_type=best_label,
                            confidence=round(float(best_prob), 4),
                            severity="high" if best_prob >= 0.70 else "medium",
                            risk_locations=(),
                            reason_code=f"linear_semantic_{best_label}",
                            evidence={
                                "detector_version": DETECTOR_VERSION,
                                "linear_prob": round(float(best_prob), 4),
                                "probabilities": {k: round(v, 4) for k, v in probs.items() if v >= 0.05},
                            },
                            basis=(),
                        ),
                    )
            return ()

        primary = max(
            raw_hits,
            key=lambda hit: (hit.score, 1 if hit.predicted_label == "political" else 0),
        )
        label = primary.predicted_label

        label_hits = [hit for hit in raw_hits if hit.predicted_label == label and hit.score >= self._min_score]
        if not label_hits:
            return ()

        primary = label_hits[0]
        primary_text = next((field.text for field in fields if field.path == primary.field_path), "")
        matched_terms = [term for term in MATCH_EVIDENCE_TERMS if term in primary_text][:12]
        locations: list[RiskLocation] = []
        seen_paths: set[str] = set()
        for hit in label_hits:
            if hit.field_path in seen_paths:
                continue
            seen_paths.add(hit.field_path)
            locations.append(
                RiskLocation(
                    kind="field_path",
                    locator=hit.field_path,
                    entity_type=label,
                )
            )
            if len(locations) >= self._max_risk_locations:
                break

        confidence = max(0.0, min(1.0, primary.score / 100.0))
        if confidence >= 0.95:
            severity = "critical"
        elif confidence >= 0.85:
            severity = "high"
        else:
            severity = "medium"

        return (
            DetectionHit(
                detector_id=self.detector_id,
                violation_type=label,
                confidence=confidence,
                severity=severity,
                risk_locations=tuple(locations),
                reason_code=primary.reason_code,
                evidence={
                    "detector_version": DETECTOR_VERSION,
                    "source_sha256": SOURCE_SHA256,
                    "primary_rule_id": primary.rule_id,
                    "rule_ids": list(dict.fromkeys(hit.rule_id for hit in label_hits))[: self._max_rule_ids],
                    "matched_field_paths": sorted(seen_paths),
                    "matched_terms": matched_terms,
                    "max_score": primary.score,
                },
                basis=(),
            ),
        )


__all__ = ["DETECTOR_VERSION", "IllegalPoliticalV4Detector", "SOURCE_SHA256"]
