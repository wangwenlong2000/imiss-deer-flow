---
name: location-matcher
description: 当需要通过街景照片、文字描述、地标名称、建筑物特征、道路信息、商铺招牌等视觉或语义线索来定位实际地点的准确地址或经纬度时，使用此 skill。典型触发场景包括：1）询问照片拍摄位置（如"这张照片在哪里拍的？"、"这是哪个街道？"）；2）根据文字描述查找地点（如"有一个LAFORET SELECT招牌的地方在哪里？"、"描述中的十字路口对应什么位置？"）；3）验证某地点是否存在街景记录（如"XX路XX号有街景吗？"、"数据库里有这个位置的街景图像吗？"）；4）地址与坐标互转后的位置确认（如"这个地址对应的街景长什么样？"、"这个经纬度是什么地方？"）；5）询问图片中的建筑在哪里（如"找到有这个红色邮筒的街道"、"这个大厦在哪里？"）


---

# location-matcher

## 数据源
Elasticsearch 数据库的索引 `street` 中包含街景图像和相关位置信息元数据，每条文档代表一个街景图像及其相关信息，可以通过检索该索引来找到与用户输入的文本描述或图片相匹配的街景图像，并返回其位置信息（地址和经纬度）。

## 必须执行的交付流程

图片查询必须执行检索CLI，不能只看招牌猜测坐标。检索结果含`manifest_path`、`candidate_images`，**返回候选不等于已经匹配**。

1. 检索时传入 `--output-dir /mnt/user-data/outputs/street-location`（沙箱中也会默认导出）。原图从NAS读取，缺失时尝试本地 `/mnt/datasets/street/streetview_meta`，复制到本会话outputs。
2. 对所有检索尝试返回的每个 `candidate_images` 路径实际调用 `view_image`；必须查看导出的图片，不要只引用NAS源路径。
3. 查看后运行 `/opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/location-matcher/scripts/finalize_match.py --manifest "最后一次检索返回的manifest_path" --matched-id "实际匹配候选的id" --reason "基于查看结果的具体匹配依据"`。
4. 没有匹配时将 `--matched-id ...` 换为 `--no-match`，同样提供 `--reason`；无候选也须生成证据。原图缺失则说明无法核验，不能声称成功。
5. finalizer会从检索记录取坐标，查询真实文字地址，并生成 `evidence.json`。对返回的全部 `files` 调用 `present_files`，最终逐字复制其 `/mnt/user-data/outputs/...` 下载链接，严禁翻译、替换或猜测文件名（evidence.json必须逐字使用）。不要把 `/mnt/nas/...` 写成网页下载链接。
6. 地图接口失败时，`address`为null，明确说“文字地址暂不可用”，保留匹配记录经纬度。地址来自附近地图对象，不能把附近门牌断言成精确拍摄门牌；标明Photon / © OpenStreetMap contributors及其返回的attribution_url。

## 检索流程

### 1 输入解析
- 根据上下文抽取目标街景的描述文本 `description`（如果有文本输入）
- 根据上下文抽取图片路径 `image_path`（如果有图片输入）
- 从上下文抽取粗定位信息：地址 `address` 或 经纬度 `latitude/longitude`。（如果有）

### 2 地址转经纬度（可选）
如果上下文提供了地址但没有经纬度，调用真实地理编码脚本将地址转换为WGS84经纬度。只有status=success且coordinate_system=WGS84时才可用作地理过滤；失败或地址歧义时不使用固定坐标，不据此限制检索范围。

执行以下脚本：
```bash
/opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/location-matcher/scripts/geocoding.py --address "提取的地址文本"
```

输出结果示例：
```json
{
  "latitude": 35.654008,
  "longitude": 139.705398
}
```

### 3 目标字段确定
执行 es_get_mapping 脚本查看索引字段结构，确定可用的目标字段和坐标字段。

```bash
/opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/location-matcher/scripts/es_get_mapping.py --index street
```

- 根据需要动态确定返回字段

### 4 执行位置匹配检索

执行 es_retrieve_topk.py 脚本获取 Top-k 结果：

**基于图片检索**示例命令：
```bash
/opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/location-matcher/scripts/es_retrieve_topk.py --target-field id,address,metadata.latitude,metadata.longitude --index street --k 3 --output-dir /mnt/user-data/outputs/street-location --center-latitude 35.654008 --center-longitude 139.705398 --max-distance 2000 --image-path /path/to/image.jpg
```

**基于文本描述检索**示例命令：
```bash
/opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/location-matcher/scripts/es_retrieve_topk.py --target-field id,address,metadata.latitude,metadata.longitude --index street --k 3 --output-dir /mnt/user-data/outputs/street-location --description "A Japanese urban street scene with LAFORET SELECT signage" --center-latitude 35.654008 --center-longitude 139.705398 --max-distance 2000
```

**参数说明：**
- **必填参数：**
  - `--target-field`：希望返回的目标字段，支持逗号分隔多个字段，例如 `id,address,metadata.latitude,metadata.longitude`
- **可选参数：**
  - `--index`：检索索引名，默认 `street`
  - `--k`：返回结果数量，默认 `3`
  - `--description`：文本描述（如果有文本输入）
  - `--image-path`：图片路径（如果有图片输入）
  - `--center-latitude` / `--center-longitude` / `--max-distance`：地理过滤中心和半径（米）（如果有地理过滤需求）
- **注意：** 目前不支持同时输入文本描述 `description` 和图片 `image-path` 进行单次检索，需根据实际输入选择其一作为检索条件。如果可以分别执行两次检索（一次文本、一次图片），则分别执行并对结果进行融合。

### 5 验证检索结果（必须逐个检验每条文档的街景图片）
- 使用 `view_image` 工具查看检索结果中的每个 `source_path` 对应的街景图片，判断哪一条文档的街景图片与输入描述或图片匹配

#### 如果发现匹配的文档
运行上述finalize_match.py生成**`evidence.json`**及可下载图片；不要手工捏造坐标或地址。证据包含以下要素：
  - **id**：与输入描述或图片匹配的文档 ID（`id`）
  - **地理位置信息**：该文档记录的地址字段（`address`）及精确坐标（`metadata.latitude`, `metadata.longitude`）
  - **source_path**： 原source_path以及本会话导出图片路径
  - **判断依据**：说明检索结果与输入描述或图片匹配的依据，如图片中的哪些特征与输入描述或图片匹配



#### 如果检索到的文档与目标不匹配，说明匹配失败

### 5.5 经纬度转地址
由finalize_match.py自动调用真实Photon查询，坐标保持检索记录的WGS84原值。诊断时可直接运行：

```bash
/opt/rs-venv/bin/python /mnt/skills/custom/street_view_image/location-matcher/scripts/reverse_geocoding.py --latitude 35.654008 --longitude 139.705398
```

`--lat/--lon`也是可用别名。仅`status=success`且实际返回的address可作为附近地图地址；失败时无文字地址。不要复用历史示例地址。

### 6 生成回答

- **成功匹配场景：**
  - 输出检索结果中的地址信息
  - 概述检索结果以及判断依据，说明为什么认为该结果与输入描述或图片匹配
  - 在回答中引用匹配图片，并优先使用 Markdown 链接形式，例如 `[查看匹配图片](/mnt/user-data/outputs/实际导出路径)`，供用户点击查看原图

- **匹配失败场景：**
  - 向用户明确说明：未找到匹配的街景信息，并解释可能原因（如地理范围限制、描述不够具体、数据库中不存在该位置街景等）

---

## 重要提醒

1. **执行环境：** 沙箱使用 `/opt/rs-venv/bin/python`，其中已安装 requests 和 Elasticsearch 客户端；不要调用不存在的 Conda 环境。宿主机开发时使用安装了本技能 pyproject.toml 依赖的 Python
2. **路径格式：** 所有脚本路径必须使用绝对路径格式 `/mnt/skills/custom/street_view_image/location-matcher/scripts/...`
3. **工具调用规范：** 调用工具时的 `description` 字段一律使用**中文**描述
4. **结果验证：** **必须在答案中引用匹配图片， **推荐输出方式：** 为了确保前端可点击，优先在最终回答中输出 Markdown 链接，例如 `[查看匹配图片](/mnt/user-data/outputs/实际导出路径)`

## 服务连接与失败处理

- 嵌入服务地址：`--model-service-url` 参数优先，其次 `STREETMODEL_BASE_URL`、`MODEL_SERVICE_URL`，默认 `http://localhost:3130`。
- `localhost` 仅在服务与沙箱共享网络命名空间，或主机网络沙箱已建立本机 SSH 转发时可用。桥接网络应配置实际可达的服务地址；不能直接照抄 localhost。
- 服务地址可通过项目 `sandbox.environment.STREETMODEL_BASE_URL` 注入。确认真实运维地址后再配置；不要轮询猜测服务器或改动索引。
- 脚本返回 `MODEL_SERVICE_CONNECTION_FAILED`、`MODEL_SERVICE_TIMEOUT` 或 HTTP 错误时，报告连接失败及具体服务地址。不得把连接失败说成“未检索到匹配地点”，也不得仅凭招牌猜精确位置。
- 检索出的候选必须逐一查看原图；不能查看时说明尚未完成视觉核验。

## 按需升级几何精排（效率优先策略）

本技能作为街景定位的**默认快通道**（负责文字/招牌/地址查询以及常规单张街景图在 ES `street` 索引中的快速检索）。以下情形按需升级或转交 `patch-netvlad-matcher`：
- 当 ES `street` 召回的 Top-1 与 Top-2 分数接近、或 `view_image` 视觉审阅仍难以区分相似街景时，可调用 `/mnt/skills/custom/street_view_image/patch-netvlad-matcher/scripts/patch_localize.py --query "<查询图>" --source es --es-ids "<候选id1,id2,id3>" --top-k 3 --output-dir /mnt/user-data/outputs/patch-netvlad` 做 Patch-NetVLAD + RANSAC 几何精排裁决并生成匹配连线图；
- 当用户直接上传 2 张街景图比对、要求维护/检索独立本地参考图库、或明确要求 Patch-NetVLAD / RANSAC 特征匹配连线图时，直接使用 `patch-netvlad-matcher`。
