---
name: patch-netvlad-matcher
description: 基于 Patch-NetVLAD 多尺度局部特征与 RANSAC 几何校验的街景图像几何定位、候选精重排与两图匹配核验技能。效率优先分工下，专用于：1）对比两张街景照片是否拍摄于同一地点并输出 RANSAC 内点数与匹配连线图；2）使用或维护独立本地街景参考图库（查看、增量入库、删除及本地检索）；3）当 `location-matcher` 对 ES `street` 粗召回候选存在歧义或用户明确要求几何校验/匹配连线可视化时，对 Top-3 候选做 Patch-NetVLAD 几何精重排。
---

# patch-netvlad-matcher

基于 CVPR 2021 **Patch-NetVLAD** 的街景视觉几何定位与核验 Skill，调用独立部署的本地 Patch-NetVLAD HTTP 服务（默认 `PATCH_NETVLAD_BASE_URL`，常用 `http://172.17.0.1:3131` 或 `http://127.0.0.1:3131`）。

## 与 `location-matcher` 的效率优先分工

- **优先使用本 Skill**：
  1. 用户上传 **2 张街景图**，要求判断是否为同一地点、量化几何一致性（RANSAC 内点数）或生成特征匹配连线图；
  2. 用户要求在**独立本地参考图库**中定位，或查看/添加/删除本地参考街景图；
  3. 用户明确要求使用 **Patch-NetVLAD / RANSAC 几何校验 / 特征匹配连线可视化**；
  4. `location-matcher` 从 ES `street` 召回的候选分数接近、肉眼难以区分时，作为**二阶段几何精排（默认 `--top-k 3`）**介入裁决。
- **优先交由 `location-matcher` 快通道**：
  - 纯文字描述、招牌、地址或经纬度查询；
  - 常规单张街景图在 7.7 万张 ES `street` 大库中的快速定位（无歧义、未要求连线图时）。

## 支持的数据源与能力

1. **独立本地参考图库定位（`--source local`，默认 `--top-k 3`）**
   - 直接在 Patch-NetVLAD 服务维护的独立本地参考图库上执行「全局 NetVLAD Faiss 粗召回 → 多尺度 Patch-NetVLAD 局部特征精重排 → RANSAC 几何校验」。
   - 支持通过 `patch_gallery.py` 实时查看、增量入库（附带地点名称与可选经纬度）及删除参考街景图。
2. **Elasticsearch `street` 街景图库二阶段精排（`--source es`，默认 `--top-k 3`）**
   - 复用系统现有 ES `street` 索引（支持图像 `ImAge4VPR` 向量召回、可选文本描述 `Qwen3-VL-Embedding-2B` 召回、地理围栏过滤，或直接传入 `--es-ids` 对 `location-matcher` 已召回的候选 ID 精排）加载候选原图。
   - 调用 Patch-NetVLAD 服务 `/rerank`（内置 SHA-256 LRU 特征缓存 + OpenCV 快速连线绘图）完成多尺度 Patch 几何精重排与 RANSAC 内点统计。
3. **双源联合检索（`--source both`）**
   - 同时检索 ES `street` 街景图库与独立本地参考图库，对比两套来源的 `patch_netvlad_score` 与 `ransac_inliers`（单侧暂不可用时自动保留诊断信息并输出另一侧结果）。
4. **两张街景图几何一致性核验（`patch_match_pair.py`）**
   - 直接比对两张街景照片，返回全局 L2 距离、多尺度 Patch-NetVLAD 融合分数、RANSAC 几何内点数及匹配连线可视化图。

## 标准交付流程

所有结果与图像必须输出到当前会话目录 `/mnt/user-data/outputs/patch-netvlad` 下：

1. **运行对应脚本**：
   - 本地参考图库定位：
     ```bash
     /opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/patch-netvlad-matcher/scripts/patch_localize.py \
       --query "/path/to/query.jpg" \
       --source local \
       --top-k 3 \
       --output-dir /mnt/user-data/outputs/patch-netvlad
     ```
   - 对 ES `street` 候选做二阶段几何精排（可直接 `--es-ids id1,id2,id3` 复用 `location-matcher` 候选，或自动召回 Top-3）：
     ```bash
     /opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/patch-netvlad-matcher/scripts/patch_localize.py \
       --query "/path/to/query.jpg" \
       --source es \
       --top-k 3 \
       --output-dir /mnt/user-data/outputs/patch-netvlad
     ```
   - 两图直接几何核验：
     ```bash
     /opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/patch-netvlad-matcher/scripts/patch_match_pair.py \
       --query "/path/to/img_a.jpg" \
       --reference "/path/to/img_b.jpg" \
       --output-dir /mnt/user-data/outputs/patch-netvlad
     ```
   - 本地参考图库管理（查看 / 入库 / 删除）：
     ```bash
     /opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/patch-netvlad-matcher/scripts/patch_gallery.py list
     /opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/patch-netvlad-matcher/scripts/patch_gallery.py add \
       --image "/path/to/ref.jpg" --place-name "东京站丸之内南口" --latitude 35.6812 --longitude 139.7671
     /opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/patch-netvlad-matcher/scripts/patch_gallery.py remove --id "ref_xxx"
     ```
2. **视觉核验**：对脚本返回的 `visualization_path`（以及 ES 模式下导出的最佳匹配候选图）调用 `view_image` 进行实际查看，结合 `patch_netvlad_score`、`ransac_inliers` 与画面细节给出可信度判断。
3. **文件交付**：对脚本返回的 `files` 列表调用 `present_files`，并在最终中文回答中逐字给出其 `/mnt/user-data/outputs/...` 链接，例如 `[查看 Patch 匹配连线图](/mnt/user-data/outputs/...)` 与 `[下载定位报告 JSON](/mnt/user-data/outputs/...)`。

## 服务连接与失败处理

- Patch-NetVLAD 服务地址优先级：`--service-url` → `PATCH_NETVLAD_BASE_URL` → `http://172.17.0.1:3131`（宿主机直接调用时可设为 `http://127.0.0.1:3131`）。
- 当脚本返回 `PATCH_NETVLAD_CONNECTION_FAILED`、`PATCH_NETVLAD_TIMEOUT` 或 HTTP 错误时，必须明确向用户报告服务连接失败和具体 URL，不要将其误报为“未找到匹配地点”。
- 坐标与文字地址：若命中结果包含 WGS84 经纬度，脚本会尝试调用 Photon 反地理编码补充附近文字地址；反查失败时 `address` 为 `null`，保留核验后的原始经纬度并明确说明文字地址暂不可用。
- 工具调用规范：执行沙箱脚本时，`description` 字段一律使用**中文**描述；不要伪造坐标或编造匹配连线结果。
