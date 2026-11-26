import { useEffect, useState } from 'react';

type Account = { id:string; cash:number; inventory:number; cash_locked:number; inventory_locked:number; available_cash:number; available_inventory:number; pnl_at_mark:number; equity_at_mark:number };
type Order = { id:number; account:string; side:'buy'|'sell'; limit_price:number; quantity:number; remaining:number; status:string };
type Fill = { id:number; maker:number; taker:number; buyer:string; seller:string; price:number; quantity:number };
type Event = { id:number; stable_id:string; kind:string; payload:string };
type State = { accounts:Account[]; orders:Order[]; fills:Fill[]; events:Event[]; state_hash:string; reference_mark:number };
const empty:State = {accounts:[],orders:[],fills:[],events:[],state_hash:'',reference_mark:100};
const sessionToken=()=>sessionStorage.getItem('tradeloop-user-token')||'';
const activeToken=()=>sessionToken()||sessionStorage.getItem('tradeloop-demo-token')||'';
const authHeaders=():Record<string,string>=>activeToken()?{'Authorization': 'Bearer '+activeToken()}:{};
const get=async(path:string)=>{const r=await fetch(path,{headers:authHeaders()});if(!r.ok)throw new Error('Request failed: '+r.status);return r.json();};
const post=async (path:string, data?:object) => {const res=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json',...authHeaders()},body: data===undefined?undefined:JSON.stringify(data)});const json=await res.json();if(!res.ok)throw new Error(json.detail||'Request rejected');return json;};
const num=(n:number)=>new Intl.NumberFormat('en-US',{maximumFractionDigits:0}).format(n);
export default function App(){
  const [state,setState]=useState<State>(empty), [selected,setSelected]=useState(''),[side,setSide]=useState<'buy'|'sell'>('buy'), [price,setPrice]=useState('100'),[qty,setQty]=useState('1');
  const [error,setError]=useState(''),[info,setInfo]=useState(''),[connected,setConnected]=useState(false),[audit,setAudit]=useState('');
  const [tokenDraft,setTokenDraft]=useState(sessionStorage.getItem('tradeloop-demo-token')||''),[activeDemoToken,setActiveDemoToken]=useState(activeToken());
  const [multiUser,setMultiUser]=useState(false),[accountUser,setAccountUser]=useState(''),[loginName,setLoginName]=useState(''),[loginPassword,setLoginPassword]=useState('');
  const [signedIn,setSignedIn]=useState(!!sessionToken());
  useEffect(()=>{fetch('/api/health').then(r=>r.json()).then(x=>setMultiUser(!!x.multi_user_mode)).catch(()=>{});},[]);
  const authenticate=async(register:boolean)=>{
    setError('');setInfo('');
    try{
      if(register) await post('/api/auth/register',{username:loginName,password:loginPassword});
      const r=await post('/api/auth/login',{username:loginName,password:loginPassword});
      sessionStorage.setItem('tradeloop-user-token',r.access_token);
      setAccountUser(r.account);setSelected(r.account);setSignedIn(true);setActiveDemoToken(r.access_token);
      setLoginPassword('');setInfo('Signed in. Accounts begin with zero simulated funds; a local operator must provision balances.');
    }catch(e){setError((e as Error).message);}
  };
  const logout=async()=>{
    try{await post('/api/auth/logout');}catch{/* session may already be expired */}
    sessionStorage.removeItem('tradeloop-user-token');setSignedIn(false);setAccountUser('');
    setSelected('');setState(empty);setActiveDemoToken('');setConnected(false);
  };
  const applyToken=()=>{sessionStorage.setItem('tradeloop-demo-token',tokenDraft);setActiveDemoToken(tokenDraft);setInfo('Demo access key updated for this browser tab.');};
  const refresh=()=>get('/api/state').then(setState).catch(()=>{});
  useEffect(()=>{
    let ws:WebSocket|undefined,closed=false,timeout:ReturnType<typeof setTimeout>;
    const connect=()=>{if(closed)return;const protocol=location.protocol==='https:'?'wss:':'ws:';ws=new WebSocket(`${protocol}//${location.host}/ws/state`,sessionToken()?['tradeloop','tradeloop-user.'+sessionToken()]:activeToken()?['tradeloop','tradeloop-auth.'+activeToken()]:undefined);
      ws.onopen=()=>setConnected(true);ws.onmessage=e=>{try{setState(JSON.parse(e.data));}catch{/* ignore */}};
      ws.onclose=()=>{setConnected(false);if(!closed)timeout=setTimeout(connect,2000);};ws.onerror=()=>ws?.close();};
    refresh();connect();return()=>{closed=true;clearTimeout(timeout);ws?.close()};
  },[activeDemoToken]);
  useEffect(()=>{if(!selected&&state.accounts.length)setSelected(state.accounts[0].id)},[state.accounts,selected]);
  const account=state.accounts.find(a=>a.id===selected), open=state.orders.filter(o=>o.status==='open');
  const bid=open.filter(o=>o.side==='buy').sort((a,b)=>b.limit_price-a.limit_price),ask=open.filter(o=>o.side==='sell').sort((a,b)=>a.limit_price-b.limit_price);
  const submit=async()=>{setError('');setInfo('');if(!account){setError('Create a demo account first.');return;}try{
    const result=await post('/api/orders',{account:account.id,request_key:crypto.randomUUID(),side,price:Number(price),quantity:Number(qty)});
    setInfo(`Order #${result.order.id} ${result.order.status}. ${result.fills.length} fill(s).`);refresh();
  }catch(e){setError((e as Error).message);}};
  const seed=async()=>{setError('');try{for(const account of [{account:'Alice',cash:20000,inventory:0},{account:'Bob',cash:2000,inventory:100}]){
    try{await post('/api/accounts',account);}catch(e){if(!(e as Error).message.includes('already exists'))throw e;}}
    setSelected('Alice');setInfo('Demo accounts ready. Buy as Alice; sell as Bob.');refresh();
  }catch(e){setError((e as Error).message);}};
  const cancel=async(order:Order)=>{setError('');try{await post(`/api/orders/${order.id}/cancel?account=${encodeURIComponent(order.account)}`);refresh();}catch(e){setError((e as Error).message);}};
  const replay=async()=>{setAudit('Auditing...');try{const r=await get('/api/replay-audit');if(r.ok)setAudit(`${r.commands} commands verified; hashes match: ${r.original_hash.slice(0,14)}…`);else setAudit(JSON.stringify(r));}catch(e){setAudit((e as Error).message);}};
  const auditLedger=async()=>{setAudit('Checking ledger, reservations and outbox...');try{const r=await get('/api/invariant-audit');setAudit(r.ok?`PASS: ${r.fills_checked} fills, ${r.ledger_entries_checked} ledger postings, ${r.orders_checked} orders and ${r.outbox_events_checked} outbox events reconciled.`:`FAILED: ${r.errors.join('; ')}`);}catch(e){setAudit((e as Error).message);}};
  const chaos=async()=>{setAudit('Executing isolated crash tests...');try{const r=await post('/api/demo/chaos-audit');setAudit(`${r.faults_injected} process kills: clean rollback; exactly one retry fill; ${r.ledger_rows_after_retry} balanced ledger rows.`);}catch(e){setAudit((e as Error).message);}};
  if(multiUser && !signedIn)return <main style={{maxWidth:460,margin:'9vh auto',padding:24}}>
    <h1>TradeLoop secure demo sign-in</h1><p>Individual local simulation accounts. No real money.</p>
    <label>USERNAME</label><input value={loginName} autoComplete="username" onChange={e=>setLoginName(e.target.value)}/>
    <label>PASSWORD (12+ characters)</label><input type="password" value={loginPassword} autoComplete="current-password" onChange={e=>setLoginPassword(e.target.value)}/>
    <div style={{display:'flex',gap:12,marginTop:20}}>
      <button className="primary buybg" onClick={()=>authenticate(false)}>Sign in</button>
      <button className="ghost" onClick={()=>authenticate(true)}>Create demo account</button>
    </div>{error&&<p className="alert error">{error}</p>}
    <p className="warning">Registration creates a zero-balance account. A local operator must provision fictional funds before trading. This is not a live financial service.</p>
  </main>;
  return <div className="shell"><aside className="sidebar"><div className="logo"><span className="mark">↗</span><div>TRADE<span>LOOP</span><small>SIMULATION EXCHANGE</small></div></div>
    <div className="section-label">WORKSPACE</div><div className="navitem active">◈ &nbsp; Trading Terminal</div><div className="navitem">◫ &nbsp; Account Positions</div><div className="navitem">≋ &nbsp; Settlement Ledger</div>
    {multiUser&&<div className="mini">Signed in: {accountUser||selected}<button className="ghost" onClick={logout}>Log out</button></div>}
    {!multiUser&&<><div className="section-label" style={{marginTop:28}}>DEMO ACCESS</div>
    <div className="mini" style={{display:'block'}}><input aria-label="Optional demo access key" type="password" autoComplete="off" value={tokenDraft} onChange={e=>setTokenDraft(e.target.value)} placeholder="Access key (if enabled)" style={{width:'100%',marginBottom:8}}/><button className="ghost" onClick={applyToken}>Apply key</button></div>
    </>}
    <div className="section-label" style={{marginTop:38}}>SYSTEM HEALTH</div><div className="mini"><span className={connected?'dot':'dot red'}/>{connected?'WebSocket live':'Reconnecting...'}</div><div className="mini"><span className="dot"/> C++17 matching</div><div className="mini"><span className="dot"/> SQLite atomic ledger</div>
    <div className="foot">OPEN-SOURCE ENGINEERING DEMO<br/>No real assets • No live trading<br/><a href="https://github.com/olabs123-hue/TradeLoop" target="_blank" rel="noreferrer">View source ↗</a></div></aside>
    <main><header><div><div className="eyebrow">TRADING OVERVIEW / SIM-USD</div><h1>Trading Terminal <span>↗</span></h1><p>Explore execution, settlement and account positions in real time.</p></div><div className="tag">● SIMULATION MODE</div></header>
    <div className="stats"><div className="stat"><label>Settled fills</label><strong>{num(state.fills.length)}</strong><small>Ledger-backed executions</small></div><div className="stat"><label>Active limit orders</label><strong>{num(open.length)}</strong><small>Across demo accounts</small></div><div className="stat"><label>Event stream</label><strong>{num(state.events.length)}</strong><small>Persisted outbox events</small></div><div className="stat"><label>Reference mark</label><strong>{state.reference_mark} <em>ticks</em></strong><small>Fictional mark-to-market</small></div></div>
    <div className="columns"><section className="panel orderbook"><div className="panelhead"><div><h2>Live Order Book</h2><small>Price-time priority · SIM-USD</small></div><span className="live">● LIVE</span></div>
    <div className="book-head"><span>PRICE</span><span>QTY</span><span>OWNER</span></div><div className="booklist">{ask.slice(0,8).reverse().map(o=><div className="bookrow" key={o.id}><span className="sell">{num(o.limit_price)}</span><span>{num(o.remaining)}</span><span>{o.account}</span></div>)}{!ask.length&&<div className="muted">No sell orders</div>}</div>
    <div className="spread">REFERENCE MARK &nbsp; {state.reference_mark} TICKS</div><div className="booklist">{bid.slice(0,8).map(o=><div className="bookrow" key={o.id}><span className="buy">{num(o.limit_price)}</span><span>{num(o.remaining)}</span><span>{o.account}</span></div>)}{!bid.length&&<div className="muted">No buy orders</div>}</div></section>
    <section className="panel ticket"><div className="panelhead"><div><h2>Place Order</h2><small>Limit orders only · fully reserved</small></div></div><label>TRADING ACCOUNT</label><div className="horizontal"><select value={selected} onChange={e=>setSelected(e.target.value)}>{state.accounts.map(a=><option key={a.id}>{a.id}</option>)}</select>{!multiUser&&<button className="ghost" onClick={seed}>+ Demo</button>}</div>
    <div className="switch"><button className={side==='buy'?'selected buybg':''} onClick={()=>setSide('buy')}>Buy / Long</button><button className={side==='sell'?'selected sellbg':''} onClick={()=>setSide('sell')}>Sell</button></div>
    <label>LIMIT PRICE (TICKS)</label><input type="number" min="1" value={price} onChange={e=>setPrice(e.target.value)}/><label>QUANTITY (UNITS)</label><input type="number" min="1" value={qty} onChange={e=>setQty(e.target.value)}/>
    <div className="balance"><span>Available cash</span><b>{num(account?.available_cash??0)}</b><span>Available inventory</span><b>{num(account?.available_inventory??0)}</b><span>Estimated notional</span><b>{num(Number(price)*Number(qty))}</b></div>
    <button className={side==='buy'?'primary buybg':'primary sellbg'} onClick={submit}>Submit {side==='buy'?'Buy':'Sell'} Order →</button>{error&&<div className="alert error">{error}</div>}{info&&<div className="alert info">{info}</div>}</section></div>
    <div className="columns lower"><section className="panel"><div className="panelhead"><div><h2>Account Positions</h2><small>Live cash, asset inventory and synthetic P&amp;L</small></div></div><div className="tablewrap"><table><thead><tr><th>ACCOUNT</th><th>CASH</th><th>ASSETS</th><th>LOCKED</th><th>P&amp;L @ MARK</th></tr></thead><tbody>{state.accounts.map(a=><tr key={a.id}><td>{a.id}</td><td>{num(a.cash)}</td><td>{num(a.inventory)}</td><td>{num(a.cash_locked)} / {num(a.inventory_locked)}</td><td className={a.pnl_at_mark>=0?'buy':'sell'}>{a.pnl_at_mark>=0?'+':''}{num(a.pnl_at_mark)}</td></tr>)}</tbody></table></div></section>
    <section className="panel"><div className="panelhead"><div><h2>Recent Settlements</h2><small>Balanced cash and asset transfers</small></div></div><div className="tablewrap"><table><thead><tr><th>FILL</th><th>BUYER</th><th>SELLER</th><th>PRICE</th><th>QTY</th></tr></thead><tbody>{state.fills.slice(-8).reverse().map(f=><tr key={f.id}><td>#{f.id}</td><td>{f.buyer}</td><td>{f.seller}</td><td>{num(f.price)}</td><td>{num(f.quantity)}</td></tr>)}</tbody></table></div></section></div>
    <div className="columns lower"><section className="panel"><div className="panelhead"><div><h2>Open Orders</h2><small>Cancel your simulation reservations</small></div></div><div className="tablewrap"><table><thead><tr><th>ID</th><th>OWNER</th><th>SIDE</th><th>LIMIT</th><th>REMAINING</th><th></th></tr></thead><tbody>{open.map(o=><tr key={o.id}><td>#{o.id}</td><td>{o.account}</td><td className={o.side==='buy'?'buy':'sell'}>{o.side.toUpperCase()}</td><td>{o.limit_price}</td><td>{o.remaining}</td><td><button className="cancel" onClick={()=>cancel(o)}>Cancel</button></td></tr>)}</tbody></table></div></section><section className="panel"><div className="panelhead"><div><h2>Replay &amp; Integrity</h2><small>Offline rebuild from committed commands</small></div></div><p className="digest">Current state SHA-256<br/><code>{state.state_hash||'—'}</code></p>{!multiUser&&<><button className="ghost" onClick={auditLedger}>Verify ledger invariants</button> <button className="ghost" onClick={replay}>Run deterministic replay audit</button> <button className="ghost" onClick={chaos}>Test isolated SIGKILL recovery</button></>}{audit&&<p className="audit">{audit}</p>}<p className="warning">Local demonstration only. Optional shared demo access key; no per-user isolation, Kafka transaction guarantees or production exchange connectivity.</p></section></div>
    <footer>TradeLoop v0.5 · Synthetic accounts &amp; prices · No real money · Not investment advice</footer>
    </main></div>
}
