// Tells the test that the flow has come to STEP, and waits until the test has done its part of it: cut
// the network, let someone else write, look at the log. What it answers is in `output`.
const answer = http.post(`${CONTROL}/${STEP}`, { body: '' });
if (!answer.ok) throw new Error(`${STEP}: ${answer.body}`);
const values = json(answer.body);
for (const name of Object.keys(values)) output[name] = values[name];
