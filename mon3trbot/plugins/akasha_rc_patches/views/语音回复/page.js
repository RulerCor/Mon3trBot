'use strict';
const $ = id => document.getElementById(id);
const sdk = window.AstrBotPluginView || window.AstrBotPluginPage;
const endpoint = 'voice-reply';
const form = $('settings');
let model = null, busy = false;

function draft() {
  return {enabled: $('enabled').checked, private: $('private').valueAsNumber,
    group: $('group').valueAsNumber, provider: $('provider').value};
}

function changed() {
  const values = draft();
  return model && Object.keys(values).some(key => values[key] !== model.settings[key]);
}

function status(message, error = false) {
  $('status').textContent = message;
  $('status').dataset.error = String(error);
}

function controls() {
  const values = draft();
  $('reload').disabled = busy || !sdk;
  for (const id of ['enabled', 'private', 'group', 'provider']) $(id).disabled = busy || !model;
  $('save').disabled = busy || !changed() || !form.checkValidity();
  for (const button of $('presets').querySelectorAll('button')) {
    const [privateRate, groupRate] = model.presets[button.dataset.preset];
    button.disabled = busy;
    button.setAttribute('aria-pressed', String(privateRate === values.private && groupRate === values.group));
  }
  const notice = $('provider-status');
  notice.hidden = !model || (values.provider ? model.providers.includes(values.provider) : model.providers.length > 0);
  notice.textContent = values.provider ? '所选语音提供商不可用，请切换或重新配置。' :
    '请在 AstrBot 的模型提供商页面添加语音合成服务。';
}

function apply(response) {
  if (response?.status === 'error' || !response?.settings || !Array.isArray(response.providers)) {
    throw new Error(response?.message || '无法读取语音设置。');
  }
  model = response;
  const values = model.settings;
  $('enabled').checked = values.enabled;
  $('private').value = values.private;
  $('group').value = values.group;
  const options = [new Option('跟随会话 TTS', ''), ...model.providers.map(id => new Option(id, id))];
  if (values.provider && !model.providers.includes(values.provider)) {
    options.push(new Option(`${values.provider}（不可用）`, values.provider));
  }
  $('provider').replaceChildren(...options);
  $('provider').value = values.provider;
  $('presets').replaceChildren(...Object.entries(model.presets).map(([label, [privateRate, groupRate]]) => {
    const button = document.createElement('button');
    button.type = 'button';
    button.dataset.preset = label;
    button.textContent = label;
    button.title = `私聊 ${privateRate}% / 群聊 ${groupRate}%`;
    button.onclick = () => {
      $('private').value = privateRate;
      $('group').value = groupRate;
      controls();
    };
    return button;
  }));
  form.hidden = false;
}

async function load() {
  if (busy || (changed() && !window.confirm('放弃未保存的更改并重新读取？'))) return;
  busy = true;
  controls();
  status('正在读取设置…');
  try {
    await sdk.ready();
    apply(await sdk.apiGet(endpoint));
    status('');
  } catch (error) {
    status(error.message, true);
  } finally {
    busy = false;
    controls();
  }
}

$('reload').onclick = load;
form.oninput = controls;
form.onsubmit = async event => {
  event.preventDefault();
  if ($('save').disabled) return;
  const settings = draft();
  busy = true;
  controls();
  status('正在保存…');
  try {
    apply(await sdk.apiPost(endpoint, {settings, revision: model.revision}));
    status('已保存，即时生效。');
  } catch (error) {
    status(error.message, true);
  } finally {
    busy = false;
    controls();
  }
};

if (sdk) load();
else status('请从 AstrBot 插件面板打开此页。', true);
