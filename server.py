import asyncio,json,secrets,re,time
from websockets.asyncio.server import serve
rooms={}
async def handler(ws):
 room=None; uid=secrets.token_hex(6); last=0
 async def broadcast(m):
  await asyncio.gather(*(p['ws'].send(json.dumps(m)) for p in list(rooms.get(room,{}).values())),return_exceptions=True)
 async def roster():
  await broadcast({'type':'roster','players':[{'id':i,'name':p['name'],'result':p.get('result','')} for i,p in rooms.get(room,{}).items()]})
 try:
  async for raw in ws:
   try: m=json.loads(raw); typ=m.get('type')
   except Exception: continue
   if typ=='join' and room is None:
    code=str(m.get('room','')).upper(); name=str(m.get('name','')).strip()[:24]
    if not re.fullmatch('[A-Z0-9]{4,12}',code) or not name or len(rooms.get(code,{}))>=4:
     await ws.send(json.dumps({'type':'error','message':'Use a 4–12 character room code and name; max 4 drivers.'}));continue
    room=code;rooms.setdefault(room,{})[uid]={'ws':ws,'name':name};await ws.send(json.dumps({'type':'joined','id':uid,'room':room}));await roster()
   elif room:
    players=rooms[room];p=players[uid]
    if typ=='start' and uid==next(iter(players)) and type(m.get('race')) is int and 0<=m['race']<=4:
     for q in players.values():q.pop('result',None)
     await broadcast({'type':'start','race':m['race'],'ids':list(players)});await roster()
    elif typ=='state' and time.monotonic()-last>.06:
     last=time.monotonic()
     try: s=float(m['s']);l=float(m['l']);assert 0<=s<=5000 and -8<=l<=8
     except Exception:continue
     await broadcast({'type':'state','id':uid,'s':s,'l':l,'vehicle':'bus' if m.get('vehicle')=='bus' else 'truck'})
    elif typ=='chat':await broadcast({'type':'chat','name':p['name'],'text':str(m.get('text',''))[:160]})
    elif typ=='result':p['result']=str(m.get('text',''))[:40];await roster()
 finally:
  if room:
   rooms[room].pop(uid,None)
   if not rooms[room]:rooms.pop(room)
   else:await roster()
async def main():
 async with serve(handler,'0.0.0.0',8765,max_size=4096):await asyncio.Future()
if __name__=='__main__':asyncio.run(main())
