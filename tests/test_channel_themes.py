from fastapi.testclient import TestClient
from app.main import app
from app import queries


def test_video_channel_themes(monkeypatch):
    for name in ('get_battle_summary', 'get_overtime_summary',
                 'get_bucket_list_summary', 'get_stereotypes_view'):
        monkeypatch.setattr(queries, name, lambda _: None)
    client = TestClient(app)
    for channel_id, expected in [(1, 'dude-perfect'), (2, 'almost-athletes'),
                                 (3, 'dude-perfect'), (4, 'dude-perfect'),
                                 (None, 'dude-perfect')]:
        video = dict(id=1, title='Theme test', channel_id=channel_id,
                     channel_title='Almost Athletes' if channel_id == 2 else 'Dude Perfect',
                     youtube_video_id='test', availability_status='Public', songs=[])
        monkeypatch.setattr(queries, 'get_video_detail_page', lambda _: video)
        response = client.get('/videos/1')
        assert response.status_code == 200
        assert f'data-channel-theme="{expected}"' in response.text
        assert 'channel-themes.css' in response.text


def test_main_video_search_is_scoped(monkeypatch):
    calls = []
    def search(q, limit=50, channel_id=None):
        calls.append(channel_id)
        return []
    monkeypatch.setattr(queries, 'search_videos', search)
    client = TestClient(app)
    assert client.get('/videos?q=test').status_code == 200
    assert client.get('/api/videos?q=test').status_code == 200
    assert calls == [1, 1]
