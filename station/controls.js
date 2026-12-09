import { profileNames } from '../intent/conditions.js';
import { element, labeled, mount, numberField, options } from './elements.js';

export function bindControls({ model, cards, refresh, status }) {
  const root = mount('controls');
  const profile = options(profileNames(), model.conditions.snapshot().profile);
  profile.id = 'profile';
  profile.addEventListener('change', () => model.conditions.setProfile(profile.value));
  const edition = options([
    { value: 'day', label: '日班' },
    { value: 'night', label: '夜班' },
  ], 'day');
  edition.id = 'edition';
  edition.addEventListener('change', () => cards.edition(edition.value));
  const background = element('input');
  background.type = 'checkbox';
  background.id = 'background';
  background.addEventListener('change', () => model.conditions.background(background.checked));
  const dwell = numberField(model.dwellMs, 0, 5000, value => {
    model.dwell.setDelay(value);
    model.dwellMs = value;
    status('停驻门槛已设为 ' + value + ' ms');
  });
  dwell.id = 'dwell';
  const initial = model.meter.snapshot();
  const allowance = numberField(initial.limit, 0, 16777216, value => {
    model.meter.configure(value, model.meter.snapshot().lanes);
    model.emit('quota-change', model.meter.snapshot());
  });
  allowance.id = 'allowance';
  const lanes = numberField(initial.lanes, 0, 12, value => {
    model.meter.configure(model.meter.snapshot().limit, value);
    model.emit('quota-change', model.meter.snapshot());
  });
  lanes.id = 'lanes';
  root.replaceChildren(
    labeled('链路', profile),
    labeled('简报', edition),
    labeled('停驻门槛 (ms)', dwell),
    labeled('本页额度 (B)', allowance),
    labeled('预取席位', lanes),
    labeled('模拟后台', background),
  );
  const pair = mount('pair');
  pair.addEventListener('click', async () => {
    if (model.study.busy) {
      return;
    }
    const selection = cards.selected();
    model.dwell.cancel('study-start');
    try {
      const result = await model.study.measure(selection);
      status(result.detail);
    } catch (error) {
      status(error.message);
    }
    refresh();
  });
  const roundButton = mount('round');
  roundButton.addEventListener('click', async () => {
    if (model.study.busy || model.round.running) {
      return;
    }
    const selections = cards.allSelections();
    model.dwell.cancel('round-start');
    status('开始整趟预取：按目录顺序处理 ' + selections.length + ' 个当前版站');
    try {
      const summary = await model.runRound(selections);
      status('整趟完成：' + summary.ready + ' 站可打开，跳过 ' + summary.skipped +
        '，中止 ' + summary.stopped + '，未交付 ' + summary.lost +
        (summary.retainedBytes ? '；保留正文 ' + summary.retainedBytes + ' B' : ''));
    } catch (error) {
      status('整趟预取失败：' + error.message);
    }
    refresh();
  });
  return busy => {
    for (const control of [profile, edition, dwell, allowance, lanes, background, pair, roundButton]) {
      control.disabled = busy;
    }
  };
}
