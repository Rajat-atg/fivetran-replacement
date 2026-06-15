async function api(path, body) {
  const base = document.getElementById('apiBase').value.trim();
  const res = await fetch(`${base}${path}`, {
    method: body ? 'POST' : 'GET',
    headers: { 'Content-Type': 'application/json' },
    body: body ? JSON.stringify(body) : undefined
  });
  const text = await res.text();
  let parsed = text;
  try { parsed = JSON.parse(text); } catch (_) {}
  if (!res.ok) throw new Error(typeof parsed === 'string' ? parsed : JSON.stringify(parsed));
  return parsed;
}

function print(value) {
  document.getElementById('out').textContent = JSON.stringify(value, null, 2);
}

async function showHealth() {
  try { print(await api('/health')); }
  catch (e) { print({ error: String(e) }); }
}

async function validateSource() {
  try {
    const payload = {
      aws_region: document.getElementById('awsRegion').value,
      sqs_queue_url: document.getElementById('queueUrl').value,
      aws_access_key_id: document.getElementById('awsAccess').value,
      aws_secret_access_key: document.getElementById('awsSecret').value,
    };
    print(await api('/api/v1/validate/source/sqs', payload));
  } catch (e) {
    print({ error: String(e) });
  }
}

async function createTables() {
  try {
    const payload = {
      host: document.getElementById('schemaHost').value.trim(),
      database: document.getElementById('schemaDb').value.trim(),
      user: document.getElementById('schemaUser').value.trim(),
      password: document.getElementById('schemaPassword').value,
    };
    print(await api('/api/v1/schema/apply', payload));
  } catch (e) {
    print({ error: String(e) });
  }
}
