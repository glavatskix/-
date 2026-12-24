from pathlib import Path
SOURCE = (Path(__file__).resolve().parents[1] / 'api/index.py').read_text(encoding='utf-8')
import sys, types, unittest
from unittest.mock import patch
# No network or dependency installation. Mock Flask and Requests only for this unit/integration harness.
flask=types.ModuleType("flask")
class Flask:
    def __init__(self,*args): pass
    def route(self,*args,**kwargs): return lambda fn: fn
flask.Flask=Flask; flask.request=types.SimpleNamespace(args={}); flask.jsonify=lambda x:x
sys.modules["flask"]=flask; sys.modules["requests"]=types.ModuleType("requests")
m=types.ModuleType("monitor_under_test")
exec(compile(SOURCE, "api/index.py", "exec"),m.__dict__)
from datetime import datetime, timedelta, timezone
now=datetime.now(timezone.utc)
def video(vid,cid,title,days,views,*,duration="PT1H",live=False,kids=False,licensed=False,privacy="public"):
    out={"id":vid,"snippet":{"channelId":cid,"channelTitle":cid,"title":title,"publishedAt":(now-timedelta(days=days)).isoformat(),"liveBroadcastContent":"none"},
      "statistics":{"viewCount":str(views)},"contentDetails":{"duration":duration,"licensedContent":licensed},
      "status":{"privacyStatus":privacy,"madeForKids":kids}}
    if live: out["liveStreamingDetails"]={"actualStartTime":"2026-01-01T00:00:00Z","actualEndTime":"2026-01-01T01:00:00Z"}
    return out
def channel(cid, count, subs=2000):
    return {"id":cid,"snippet":{"title":cid,"publishedAt":"2020-01-01T00:00:00Z"},"statistics":{"subscriberCount":str(subs),"videoCount":str(count)},"contentDetails":{"relatedPlaylists":{"uploads":"p-"+cid}}}
class MonitorTests(unittest.TestCase):
    def test_examples_from_bad_digest(self):
        titles=["Popular Hindi DJ Song Bollywood Remix","Instagram Trending Songs | All Viral Reels Songs","Romantic Bollywood Mashup Playlist","Morning Bhajan Special","Rayo McQueen | Aprende los colores","LIVE Bhagwat Katha","Mix Cumbia | Selección de Cumbia","Happy Hindi Kids Nursery Rhymes"]
        for title in titles:
            self.assertIsNone(m.lane_for(title),title)
    def test_good_directions(self):
        for title in ["High Energy Bass House Workout Mix","Female Vocal Trance Mix","Snowy New York Nights - Vintage Jazz","Cafe Bossa Nova Music","Deep Focus Music","Sleep Ambient Music","昭和レトロ BGM","Noir Jazz Trip-Hop","Musik zum Training bass house","빈티지 재즈","JAZZ VINTAGE CAFÉ","Música para estudar lofi"]:
            self.assertIsNotNone(m.lane_for(title),title)
        self.assertIsNone(m.lane_for("Vintage Jazz — Bollywood Remix"))
    def test_long_details(self):
        self.assertEqual(m.duration_seconds("PT20M"),1200)
        self.assertEqual(m.duration_seconds("PT1H15M21S"),4521)
        self.assertEqual(m.duration_seconds("P1DT2H"),93600)
        self.assertIsNone(m.duration_seconds("invalid"))
        base=video("x","c","Bass House Workout",1,10000)
        self.assertTrue(m.long_public(base))
        for kw in [{"duration":"PT3M"},{"live":True},{"kids":True},{"licensed":True},{"privacy":"private"}]:
            self.assertFalse(m.long_public(video("x","c","Bass House Workout",1,10000,**kw)),kw)
        self.assertTrue(m.catalog_long(video("old","c","Old famous cover",90,10000,licensed=True)))
        self.assertFalse(m.long_public(video("old","c","Old famous cover",90,10000,licensed=True)))
    def test_search_budget_rotation(self):
        with patch.object(m,"SEARCH_LIMIT",20),patch.object(m,"DAYS_BACK",10):
            plan=m.search_plan(now)
            self.assertEqual(len(plan),20)
            self.assertTrue(all(x[0] and x[2]<x[3] for x in plan))
            langs=set(x[1] for i in range(8) for x in m.search_plan(now+timedelta(days=i)) if x[1])
            self.assertEqual(langs,{x[0] for x in m.MARKETS})
        with patch.object(m,"SEARCH_LIMIT",2):
            self.assertEqual(len(m.search_plan(now)),2)
            self.assertTrue(any(x[1] for x in m.search_plan(now)))
    def fixtures(self):
        vids={v["id"]:v for v in [
            video("hit1","a","Bass House Workout Mix",1,100000),
            video("hit2","a","Gym Workout Music",2,55000),
            video("jazz1","b","Snowy New York Vintage Jazz",2,30000),
            video("jazzOld","b","Vintage Jazz Cafe",60,1100000),
            video("oldNow","old","Ambient Sleep Music",1,130000),
            video("oldCover","old","Old cover",100,900000,licensed=True),
            video("live1","live","Ambient Sleep Music",1,550000,live=True),
            video("short1","short","Deep Focus Music",1,900000,duration="PT1M"),
            video("cover1","cov","Cozy Jazz cover",1,900000),
            video("slow","slow","Deep Focus Music",9,5100),
            video("partial","partial","Trip Hop Jazz",1,20000),
            video("seen","seen_c","Trance Mix",1,100000),
            video("hidden","hidden_c","Trance Mix",1,50000),
        ]}
        uploads={"a":["hit1","hit2"],"b":["jazz1","jazzOld"],"old":["oldNow","oldCover"],"partial":["partial"]}
        ch={cid:channel(cid,len(ids)) for cid,ids in uploads.items()}
        ch["hidden_c"]=channel("hidden_c",1)
        ch["hidden_c"]["statistics"]["hiddenSubscriberCount"]=True
        fresh=["hit1","hit2","jazz1","oldNow","live1","short1","cover1","slow","partial","seen","hidden"]
        calls=[]
        def api(endpoint,params,deadline=None):
            calls.append((endpoint,{k:v for k,v in params.items() if k!="key"}))
            if endpoint=="search":
                return {"items":[{"id":{"videoId":v},"snippet":{"channelId":vids[v]["snippet"]["channelId"]}} for v in fresh]}
            if endpoint=="videos":
                return {"items":[vids[v] for v in params["id"].split(",") if v in vids]}
            if endpoint=="channels":
                return {"items":[ch[c] for c in params["id"].split(",") if c in ch]}
            if endpoint=="playlistItems":
                cid=params["playlistId"][2:]
                if cid=="partial":
                    return {"items":[{"contentDetails":{"videoId":"partial"}}],"nextPageToken":"incomplete"}
                return {"items":[{"contentDetails":{"videoId":v}} for v in uploads[cid]]}
            raise AssertionError(endpoint)
        return api,calls
    def run_mocked(self,*args,redis_fail=False,send_fail=False):
        api,calls=self.fixtures(); sent=[]; persisted=[]
        def load():
            if redis_fail: raise RuntimeError("no memory")
            return ["seen"]
        def send(text,preview_url=None):
            if send_fail: raise RuntimeError("send failure")
            sent.append((text,preview_url))
        with patch.multiple(m,YOUTUBE_API_KEY="testkey",TELEGRAM_TOKEN="tt",TELEGRAM_CHAT_ID="chat",UPSTASH_URL="redis",UPSTASH_TOKEN="rt",MAX_AGE_DAYS=90,MAX_SUBS=10000,MIN_VIEWS=5000,MIN_VIEWS_PER_DAY=1000,SEARCH_LIMIT=20,DAYS_BACK=10,ALERT_LIMIT=5),patch.object(m,"api_get",side_effect=api),patch.object(m,"load_seen_ids",side_effect=load),patch.object(m,"save_seen_ids",side_effect=lambda a:persisted.append(list(a))),patch.object(m,"telegram_send_message",side_effect=send):
            result=m.run_check()
        return result,sent,persisted,calls
    def test_end_to_end_mocked(self):
        result,sent,save,calls=self.run_mocked()
        self.assertEqual([x["title"] for x in result["found"]],["Bass House Workout Mix","Snowy New York Vintage Jazz"],result)
        self.assertIn("A:",result["found"][0]["signal"])
        self.assertIn("C:",result["found"][1]["signal"])
        self.assertEqual(len(sent),1)
        self.assertTrue(sent[0][1].endswith("hit1"))
        self.assertLess(len(sent[0][0]),4000)
        self.assertEqual(save,[["seen","hit1","jazz1"]])
        self.assertEqual(result["stats"]["catalog_deferred"],1)
        self.assertEqual(result["stats"]["messages_sent"],1)
        self.assertEqual(sum(endpoint=="search" for endpoint,_ in calls),20)
        self.assertTrue(all("q" in p for endpoint,p in calls if endpoint=="search"))
        self.assertLessEqual(len(calls),60)
    def test_redis_failure_prevents_spam(self):
        r,sent,save,calls=self.run_mocked(redis_fail=True)
        self.assertEqual((sent,save,calls),([],[],[]))
        self.assertIn("Redis",r["errors"][0])
    def test_send_failure_keeps_candidates(self):
        r,sent,save,calls=self.run_mocked(send_fail=True)
        self.assertEqual((sent,save,r["found"]),([],[],[]))
        self.assertEqual(r["stats"]["waiting_for_next_run"],2)
    def test_no_network_after_deadline(self):
        with self.assertRaises(TimeoutError): m.api_get("search",{},m.time.monotonic()-1)
    def test_secret_redaction(self):
        with patch.object(m,"TELEGRAM_TOKEN","123:secret") :
            self.assertNotIn("123:secret",m.safe_error(RuntimeError("https://api.telegram.org/bot123:secret/sendMessage")))
if __name__ == "__main__":
    unittest.main(verbosity=2)
