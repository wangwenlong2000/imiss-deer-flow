"""Regression cases for the observed scene-service failures, using frozen inputs."""
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
SOURCE = Path(os.environ.get('SCENARIO_FIXES_SOURCE', ROOT))
FIXTURES = ROOT / 'docs/unverified-scenarios-eval-20261028/fixtures'
VIDEO = SOURCE / 'skills/custom/video_surveillance'
REMOTE = SOURCE / 'skills/custom/remote_sensing_image/urban-greenspace-assessment'
STREET = SOURCE / 'skills/custom/street_view_image/location-matcher/scripts'


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def cli(path, payload, tmp_path, *args):
    input_path = tmp_path / 'input.json'
    input_path.write_text(json.dumps(payload))
    result = subprocess.run([sys.executable, str(path), '--input', str(input_path), *args], capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(result.stdout)['data']


@pytest.mark.parametrize('scale,part,area,coverage,patches,total', [
    (10, 'full', 30000, 18.75, 2, 160000),
    (20, 'full', 120000, 18.75, 2, 640000),
    (10, 'left', 20000, 25, 1, 80000),
    (20, 'left', 80000, 25, 1, 320000),
])
@pytest.mark.parametrize('mask', [False, True])
def test_remote_actual_resolution_and_boundary(tmp_path, scale, part, area, coverage, patches, total, mask):
    skill = module('greenspace', REMOTE / 'scripts/main.py')
    inputs = {('green_mask' if mask else 'rs_image'): str(FIXTURES / f'synthetic_{"mask" if mask else "multispectral"}_{scale}m.tif'),
              'boundary': str(FIXTURES / f'boundary_{scale}m_{part}.geojson')}
    actual = skill.run(inputs, {'extraction': {'min_patch_size': 1}}, tmp_path / 'results')
    assert actual['green_area_m2'] == pytest.approx(area)
    assert actual['green_coverage_pct'] == pytest.approx(coverage)
    assert actual['n_patches'] == patches
    assert actual['mean_patch_size_m2'] == pytest.approx(area / patches)
    assert actual['aoi_area_m2'] == pytest.approx(total)
    metrics = json.loads(Path(actual['outputs']['metrics']).read_text())
    assert metrics['green_area_m2'] == actual['green_area_m2']
    import rasterio
    with rasterio.open(actual['outputs']['green_mask']) as src:
        assert src.nodata == 255
        assert np.count_nonzero(src.read(1, masked=True) == 1) == area / (scale * scale)
        assert src.read(1, masked=True).count() == total / (scale * scale)
    assert '未提供人口' in Path(actual['outputs']['report']).read_text()


def test_remote_hole_and_nodata_are_excluded(tmp_path):
    import rasterio
    skill = module('greenspace', REMOTE / 'scripts/main.py')
    boundary = json.loads((FIXTURES / 'boundary_10m_full.geojson').read_text())
    boundary['features'][0]['geometry']['coordinates'].append([
        [1000250, 1999750], [1000350, 1999750], [1000350, 1999650], [1000250, 1999650], [1000250, 1999750]])
    path = tmp_path / 'hole.geojson'; path.write_text(json.dumps(boundary))
    with rasterio.open(FIXTURES / 'synthetic_mask_10m.tif') as src:
        profile = src.profile; arr = src.read(1)
    arr[39, 39] = 255; profile.update(nodata=255)
    mask = tmp_path / 'mask.tif'
    with rasterio.open(mask, 'w', **profile) as dst: dst.write(arr, 1)
    result = skill.run({'green_mask': str(mask), 'boundary': str(path)}, {}, tmp_path / 'out')
    assert result['green_area_m2'] == 20000
    assert result['aoi_area_m2'] == 149900
    assert result['green_coverage_pct'] == pytest.approx(20000 / 149900 * 100)
    assert result['n_patches'] == 1


def test_remote_reprojects_boundary_and_rejects_no_overlap(tmp_path):
    from rasterio.warp import transform_geom
    skill = module('greenspace', REMOTE / 'scripts/main.py')
    boundary = json.loads((FIXTURES / 'boundary_10m_left.geojson').read_text())
    boundary.pop('crs')
    boundary['features'][0]['geometry'] = transform_geom('EPSG:3857', 'EPSG:4326', boundary['features'][0]['geometry'])
    path = tmp_path / 'wgs84.geojson'; path.write_text(json.dumps(boundary))
    inputs = {'green_mask': str(FIXTURES / 'synthetic_mask_10m.tif'), 'boundary': str(path)}
    assert skill.run(inputs, {}, tmp_path / 'out')['green_area_m2'] == 20000
    boundary['features'][0]['geometry']['coordinates'] = [[[0,0],[0.1,0],[0.1,0.1],[0,0.1],[0,0]]]
    path.write_text(json.dumps(boundary))
    with pytest.raises(ValueError, match='无交集'):
        skill.run(inputs, {}, tmp_path / 'missing')


def test_remote_geographic_and_feet_area(tmp_path):
    import rasterio
    from rasterio.transform import from_origin
    from pyproj import Geod
    skill = module('greenspace', REMOTE / 'scripts/main.py')
    transform = from_origin(120, 31, 0.01, 0.01)
    boundary = {'type':'Polygon', 'coordinates':[[[120,31],[120.02,31],[120.02,30.98],[120,30.98],[120,31]]]}
    path = tmp_path / 'aoi.geojson'; path.write_text(json.dumps(boundary))
    mask = tmp_path / 'geo.tif'
    with rasterio.open(mask, 'w', driver='GTiff', count=1, dtype='uint8', width=2, height=2, crs='EPSG:4326', transform=transform) as dst:
        dst.write(np.array([[1,1],[0,0]], dtype='uint8'), 1)
    result = skill.run({'green_mask':str(mask), 'boundary':str(path)}, {}, tmp_path / 'geo-out')
    geod = Geod(ellps='WGS84')
    pixel_area = abs(geod.polygon_area_perimeter([120,120.01,120.01,120], [31,31,30.99,30.99])[0])
    assert result['green_area_m2'] == pytest.approx(pixel_area * 2)
    assert result['green_coverage_pct'] != 50  # Latitude-dependent area weighting.
    profile = {'height':2, 'width':2, 'crs':rasterio.crs.CRS.from_epsg(2263), 'transform':from_origin(1000000,200000,10,10)}
    assert skill._pixel_areas(profile)[0,0] == pytest.approx(100 * (1200/3937)**2)


def test_ingestion_uses_relative_time_and_preserves_duration(tmp_path):
    config = tmp_path / 'config.json'; config.write_text('{"now":"2026-05-20T10:00:00+08:00"}')
    result = cli(VIDEO/'video-stream-ingestion/scripts/run.py', {'video_path':str(FIXTURES/'project_video.avi')}, tmp_path, '--config', str(config))
    assert result['started_at'] is None and result['ended_at'] is None
    assert result['camera_id'] is None
    assert result['time_reference'] == 'relative'
    assert result['duration_seconds'] == pytest.approx(8.124, abs=.001)


def test_ingestion_preserves_explicit_time(tmp_path):
    result = cli(VIDEO/'video-stream-ingestion/scripts/run.py', {'video_path':str(FIXTURES/'project_video.avi'), 'started_at':'2026-10-01T09:00:00+08:00', 'capture_seconds':2.5}, tmp_path)
    assert result['ended_at'] == '2026-10-01T09:00:02.500000+08:00'
    assert result['time_reference'] == 'absolute'


@pytest.mark.parametrize('absolute', [False, True])
def test_frame_sampling_native_frames_and_time_provenance(tmp_path, absolute):
    payload = {'video_path':str(FIXTURES/'project_video.avi'), 'start_time':1, 'end_time':2, 'output_dir':str(tmp_path/'frames')}
    if absolute: payload['started_at']='2026-10-01T09:00:00+08:00'
    config=tmp_path/'config.json';config.write_text('{"now":"2026-05-20T10:00:00+08:00"}')
    result = cli(VIDEO/'frame-sampling/scripts/run.py', payload, tmp_path, '--every-frame', '--config', str(config))
    assert len(result['frames']) == 25
    assert [f['source_frame_index'] for f in result['frames']] == list(range(25,50))
    assert result['frames'][0]['source_elapsed_seconds'] == 1
    assert result['frames'][-1]['source_elapsed_seconds'] == pytest.approx(1.96)
    assert all(f['camera_id'] is None for f in result['frames'])
    assert all(('2026-05-20' not in json.dumps(f)) for f in result['frames'])
    if absolute: assert result['frames'][0]['timestamp'] == '2026-10-01T09:00:01+08:00'
    else: assert all(f['timestamp'] is None and f['time_reference']=='relative' for f in result['frames'])


def test_interval_frames_are_not_claimed_as_native_frames(tmp_path):
    result=cli(VIDEO/'frame-sampling/scripts/run.py', {'video_path':str(FIXTURES/'project_video.avi'), 'capture_seconds':5,'output_dir':str(tmp_path/'frames')}, tmp_path)
    assert result['sampling_mode']=='interval'
    assert len(result['frames'])==5
    assert result['frames'][-1]['source_elapsed_seconds']==4


def test_relative_tracking_does_not_invent_dates(tmp_path):
    detections=[{'frame_id':f'f{i}', 'timestamp':None, 'source_elapsed_seconds':i, 'objects':[{'bbox':[i,0,i+5,5],'label':'person','confidence':.9}]} for i in [2,0,1]]
    result=cli(VIDEO/'object-tracking/scripts/run.py', {'detections':detections}, tmp_path)
    track=result['tracks'][0]
    assert track['duration_seconds']==2
    assert track['camera_id'] is None
    assert track['start_time'] is None and track['end_time'] is None
    assert track['start_elapsed_seconds']==0 and track['end_elapsed_seconds']==2
    assert track['evidence_frame_ids']==['f0','f1','f2']


def test_event_review_manifest_has_no_invented_camera_and_binds_timeline():
    skill=module('event_review',VIDEO/'single-video-event-analysis/scripts/run.py')
    frame={'frame_id':'frame_7000ms', 'timestamp_seconds':7, 'timestamp_display':'00:00:07.000'}
    manifest=skill.build_manifest({}, {}, Path('/tmp/out'),Path('/tmp/meta'),Path('/tmp/frames'),1,{},[frame])
    assert manifest['camera_id'] is None
    assert manifest['time_reference']=='relative'
    assert any('exit' in instruction and 'absent' in instruction for instruction in manifest['review_instructions'])


def test_street_service_url_and_error_are_explicit(monkeypatch):
    import requests
    monkeypatch.setenv('STREETMODEL_BASE_URL','http://configured-street:3130')
    skill=module('street_connection', STREET/'street_server.py')
    assert skill._url('/embed')=='http://configured-street:3130/embed'
    skill.configure_base_url('http://override-street:3130/')
    post=Mock(side_effect=requests.ConnectionError('refused'))
    monkeypatch.setattr(skill.requests,'post',post)
    with pytest.raises(skill.ModelServiceError) as error:
        skill.embed_text(['synthetic'])
    assert error.value.code=='MODEL_SERVICE_CONNECTION_FAILED'
    assert 'http://override-street:3130/embed' in str(error.value)
    assert post.call_args.kwargs['timeout'][0]<=5


def test_street_skill_commands_use_actual_namespace():
    content=(SOURCE/'skills/custom/street_view_image/location-matcher/SKILL.md').read_text()
    assert '/mnt/skills/custom/location-matcher/' not in content
    assert 'conda run -n deerflow-street' not in content
    assert '/opt/rs-venv/bin/python' in content


def test_event_entrypoint_decodes_the_original_avi(tmp_path):
    data=cli(VIDEO/'single-video-event-analysis/scripts/run.py', {'video_path':str(FIXTURES/'project_video.avi'), 'output_dir':str(tmp_path/'review')}, tmp_path)
    assert data['frame_count']==8
    assert data['review_frame_count']==8
    assert [f['timestamp_seconds'] for f in data['frames']]==list(range(8))
    assert all(Path(f['image_uri']).is_file() for f in data['frames'])


def test_zero_event_frames_cannot_be_reported_as_success(tmp_path,monkeypatch,capsys):
    from types import SimpleNamespace
    skill=module('empty_event_review',VIDEO/'single-video-event-analysis/scripts/run.py')
    def run(command,**kwargs):
        if command[0]=='ffprobe':
            return SimpleNamespace(returncode=0,stdout='{"format":{"duration":8}}')
        output=tmp_path/'empty-review';output.mkdir(exist_ok=True)
        (output/'metadata.json').write_text('{"chapters":[]}')
        return SimpleNamespace(returncode=0,stdout='',stderr='')
    monkeypatch.setattr(skill.subprocess,'run',run)
    monkeypatch.setattr(sys,'argv',['run.py','--video',str(FIXTURES/'project_video.avi'),'--output-dir',str(tmp_path/'empty-review')])
    assert skill.main()!=0
    assert json.loads(capsys.readouterr().out)['error_code']=='NO_FRAMES_EXTRACTED'


def test_complete_csv_export_does_not_overflow_the_sandbox_response(tmp_path):
    import csv
    skill=module('video_export',VIDEO/'video-object-analytics/scripts/export_results.py')
    frames=[{'frame_id':f'f{i:04d}','timestamp':None,'time_reference':'relative','source_elapsed_seconds':i/25,
             'timestamp_display':str(i/25),'objects':[{'object_id':f'd{i}-{j}','label':'person','confidence':.9,'bbox':[0,0,5,5]} for j in range(i%3)]} for i in range(125)]
    source=tmp_path/'detections.json';source.write_text(json.dumps({'status':'success','data':{'detections':frames}}))
    result=skill.export(source,tmp_path/'export')
    summary=result['detection']['data']['summary']
    assert summary['frame_count']==125 and summary['per_frame_preview_only']
    assert len(summary['per_frame'])==20
    assert summary['frame_detection_totals']=={'person':124}
    assert len(json.dumps(result))<12000
    with Path(result['artifacts']['per_frame_csv']).open() as f: rows=list(csv.DictReader(f))
    with Path(result['artifacts']['detection_details_csv']).open() as f: details=list(csv.DictReader(f))
    assert len(rows)==125 and len(details)==124
    assert sum(int(row['object_count']) for row in rows)==124
    assert all(not row['timestamp'] and row['time_reference']=='relative' for row in rows)


def test_no_green_with_aligned_population_has_no_fictitious_accessibility(tmp_path):
    import rasterio
    skill=module('greenspace_empty',REMOTE/'scripts/main.py')
    with rasterio.open(FIXTURES/'synthetic_mask_10m.tif') as src: profile=src.profile
    mask=tmp_path/'no-green.tif'
    with rasterio.open(mask,'w',**profile) as dst: dst.write(np.zeros((40,40),dtype='uint8'),1)
    pop=tmp_path/'population.tif';profile.update(dtype='float32')
    with rasterio.open(pop,'w',**profile) as dst: dst.write(np.arange(1600,dtype='float32').reshape(40,40),1)
    result=skill.run({'green_mask':str(mask),'boundary':str(FIXTURES/'boundary_10m_full.geojson'),'population':str(pop)}, {}, tmp_path/'out')
    assert result['green_area_m2']==0 and result['n_patches']==0
    weak=json.loads(Path(result['outputs']['weak_areas']).read_text())
    assert sum(feature['properties']['area_m2'] for feature in weak['features'])==48000
