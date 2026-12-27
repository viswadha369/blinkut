import http from 'k6/http';
import {check} from 'k6';
import {Counter} from 'k6/metrics';
const base=__ENV.BASE_URL||'http://localhost:8000';
const stock=Number(__ENV.STOCK||100);
export const options={scenarios:{flash:{executor:'shared-iterations',vus:Number(__ENV.VUS||50),iterations:Number(__ENV.ATTEMPTS||300),maxDuration:'2m'}}};
export function setup(){const store='load-'+Date.now();const res=http.post(base+'/api/eval/setup',JSON.stringify({store_id:store,product_id:'hot',stock:stock,users:Math.min(Number(__ENV.ATTEMPTS||300),10000)}),{headers:{'Content-Type':'application/json'}});if(res.status!==200)throw Error(res.body);return {store:store,users:res.json().users};}
export default function(d){const u=d.users[(__VU-1)%d.users.length];const res=http.post(base+'/api/cart/reserve',JSON.stringify({store_id:d.store,product_id:'hot',qty:1}),{headers:{'Content-Type':'application/json','Authorization':'Bearer '+u.token},tags:{name:'reserve'}});check(res,{'expected status':r=>[200,409,429].includes(r.status)});if(res.status===200){successes.add(1);} }
const successes=new Counter('reservations_accepted');
export function teardown(d){ /* k6 VU counters aggregate in summary; see verify.py for database invariant. */ }
export function handleSummary(data){const accepted=data.metrics.reservations_accepted?.values?.count||0;const excess=Math.max(0,accepted-Number(__ENV.STOCK||100));return {'results.json':JSON.stringify({accepted,oversell:excess,metrics:data.metrics},null,2),'stdout':`Accepted: ${accepted}; oversell: ${excess}\n`};}
