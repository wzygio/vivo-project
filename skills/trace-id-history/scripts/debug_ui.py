"""Local desktop tester for the same read-only query used by the skill."""
from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import re
import sys
import tkinter as tk
from tkinter import filedialog, ttk

if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from query import MODULES, SECTIONS, QueryError, run
    from report import STATUS, SOURCE, evidence, html_report, reason_text, refs, save_report, show, windows
else:
    from .query import MODULES, SECTIONS, QueryError, run
    from .report import STATUS, SOURCE, evidence, html_report, reason_text, refs, save_report, show, windows

COLUMNS = {
    '因子概览': ('产品', '监控因子', '查询状态', '记录数', '覆盖区间', '缺口', '说明'),
    '超规明细': ('产品', '监控因子', '厂别', '完整 ID', '类型', '关联输入', '站点', '参数或路径',
                 '超规依据', '发生时间', '入库序号', '来源', '命中 Glass', '事件'),
    '关联 ID': ('产品', '类型', '查询 ID', '命中因子', '入库序号'),
    '入库预警': ('序号', '产品', '入库周', '类型', '厂别', '不良分组', '不良描述', 'Lot 数'),
}


def tables(result):
    summary, details, identities, traces = [], [], [], []
    found = {}
    for query in result['queries']:
        counts = Counter((e['product'], e['section'], e['factor']) for e in query['matches'])
        for item in query['coverage']:
            product, factor, state = item['product'], item['factor'], item['status']
            count = counts[product, item['section'], factor]
            summary.append((product, factor, STATUS[state], count if state in ('hit', 'no_match', 'partial') else '—',
                            windows(item.get('windows')), windows(item.get('gaps')), reason_text(item)))
        for event in query['matches']:
            product = event['product']
            inputs = []
            for item in event['matched_inputs']:
                inputs.append(item['id'])
                scope = query['meta']['product'] or '*'
                hits = found.setdefault((scope, item['type'], item['id']), {})
                hits.setdefault(product, set()).add(event['factor'])
            details.append((product, event['factor'], event['factory'], show(event.get('entity_id')),
                            event.get('entity_type', '').title(), ', '.join(inputs),
                            event.get('step_id'), event.get('parameter'), evidence(event),
                            event.get('period') or event.get('occurred_at'), refs(event.get('source_refs', [])),
                            SOURCE[event['source']], show(event.get('glass_ids')), event['event_id']))
    for product, ids in result['ids'].items():
        for kind, values in ids.items():
            for key, indexes in values.items():
                hits = found.get((product, kind, key), {})
                if not hits:
                    identities.append(('全部启用产品' if product == '*' else product, kind.title(), key, '—', refs(indexes)))
                for name, factors in hits.items():
                    identities.append((name, kind.title(), key, ', '.join(sorted(factors)), refs(indexes)))
    for i, trace in enumerate(result.get('traces', []), 1):
        traces.append((i, trace['product'], trace['iso_week'], '趋势' if trace['kind'] == 'trend' else 'Lot',
                       trace['factory'], trace['defect_group'], trace.get('defect_desc') or '—', len(trace['lots'])))
    return dict(zip(COLUMNS, (summary, details, identities, traces)))


def _table(book, name, columns):
    frame = ttk.Frame(book)
    book.add(frame, text=name)
    tree = ttk.Treeview(frame, columns=columns, show='headings')
    for column in columns:
        width = {'覆盖区间': 260, '超规依据': 235, '发生时间': 170, '入库序号': 175,
                 '命中因子': 220, '参数或路径': 160, '完整 ID': 135, '查询 ID': 135}.get(column, 104)
        tree.heading(column, text=column)
        tree.column(column, width=width, anchor='w', minwidth=70)
    for orient, command, row, col in [('vertical', tree.yview, 0, 1), ('horizontal', tree.xview, 1, 0)]:
        bar = ttk.Scrollbar(frame, orient=orient, command=command)
        bar.grid(row=row, column=col, sticky='nsew')
        tree.configure(**{('yscrollcommand' if col else 'xscrollcommand'): bar.set})
    tree.grid(row=0, column=0, sticky='nsew')
    frame.columnconfigure(0, weight=1)
    frame.rowconfigure(0, weight=1)
    tree.tag_configure('hit', foreground='#a13c10', background='#fff4de')
    tree.tag_configure('gap', foreground='#885c14')
    return tree


class Window:
    def __init__(self, root, query=run):
        self.root, self.query = root, query
        self.pool = ThreadPoolExecutor(max_workers=1)
        self.result = None
        root.title('ID 超规历史查询')
        root.geometry('1140x715')
        root.minsize(850, 600)
        root.protocol('WM_DELETE_WINDOW', self.close)
        style = ttk.Style(root)
        style.configure('Treeview', rowheight=29)
        style.configure('Treeview.Heading', font=('Microsoft YaHei UI', 9, 'bold'))
        bar = tk.Frame(root, bg='#133249', padx=20, pady=14)
        bar.pack(fill='x')
        tk.Label(bar, text='ID 超规历史查询', bg='#133249', fg='white',
                 font=('Microsoft YaHei UI', 15, 'bold')).pack(side='left')
        tk.Label(bar, text='ID 超规     /     趋势与批次关联',
                 bg='#133249', fg='#b5e6e5').pack(side='right')
        left = ttk.Frame(root, padding=16)
        left.pack(side='left', fill='y')
        self.mode = tk.StringVar(value='手动 ID')
        for value in ('手动 ID', '入库预警'):
            ttk.Radiobutton(left, text=value, value=value, variable=self.mode,
                            command=self.switch).pack(anchor='w', pady=3)
        self.product = self.field(left, '产品型号（可选）')
        ttk.Label(left, text='查询项目').pack(anchor='w', pady=(12, 4))
        self.section = ttk.Combobox(left, values=['ID 超规', '趋势超规', '两项合查'], state='readonly')
        self.section.current(2)
        self.section.pack(fill='x')
        self.section.bind('<<ComboboxSelected>>', lambda _: self.switch())
        self.api = ttk.Frame(left)
        self.start = self.field(self.api, '起始日期   YYYY-MM-DD')
        self.end = self.field(self.api, '截止日期   YYYY-MM-DD')
        ttk.Label(self.api, text='入库预警类型').pack(anchor='w', pady=(12, 4))
        self.kind = ttk.Combobox(self.api, values=['全部', '趋势', 'Lot'], state='readonly', width=25)
        self.kind.current(0)
        self.kind.pack(fill='x')
        ttk.Label(self.api, text='日期留空查询上一完整周。\n前段历史不限于入库周。', foreground='#466070').pack(pady=14, anchor='w')
        self.manual = ttk.Frame(left)
        self.lots = self.id_box('Lot ID')
        self.sheets = self.id_box('Sheet ID')
        ttk.Label(self.manual, text='产品留空查询全部启用产品。\nID 用空格、逗号或换行分隔。\n9 位 Lot 可匹配 11 位批号的前 9 位。',
                  foreground='#466070').pack(pady=10, anchor='w')
        self.submit = ttk.Button(left, text='查询历史', command=self.search)
        self.submit.pack(fill='x', pady=6)
        self.save = ttk.Button(left, text='保存完整结果 JSON', command=self.export, state='disabled')
        self.save.pack(fill='x')
        self.report_button = ttk.Button(left, text='保存标准报告 HTML',
                                        command=lambda: self.export(report=True), state='disabled')
        self.report_button.pack(fill='x', pady=4)
        right = ttk.Frame(root, padding=(0, 18, 18, 18))
        right.pack(side='right', fill='both', expand=True)
        options = ttk.LabelFrame(right, text='追溯模块（默认查询全部适用模块）', padding=6)
        options.pack(fill='x', pady=(0, 10))
        self.modules = {name: tk.BooleanVar(value=True) for name in MODULES}
        self.checks = {}
        for index, (name, selected) in enumerate(self.modules.items()):
            box = ttk.Checkbutton(options, text=name, variable=selected, command=self.invalidate)
            box.grid(row=index // 3, column=index % 3, sticky='w')
            options.columnconfigure(index % 3, weight=1)
            self.checks[name] = box
        ttk.Button(options, text='全选', command=self.select_all).grid(row=0, column=3, rowspan=2)
        self.status = tk.StringVar()
        ttk.Label(right, textvariable=self.status, font=('Microsoft YaHei UI', 11, 'bold'),
                  wraplength=560).pack(anchor='w', pady=(0, 8))
        self.scope = tk.StringVar()
        ttk.Label(right, textvariable=self.scope, foreground='#466070', wraplength=560).pack(anchor='w', pady=(0, 10))
        search = ttk.Frame(right)
        search.pack(fill='x', pady=(0, 8))
        ttk.Label(search, text='筛选结果').pack(side='left')
        self.keyword = tk.StringVar()
        ttk.Entry(search, textvariable=self.keyword, width=26).pack(side='left', padx=8)
        ttk.Button(search, text='清除', command=lambda: self.keyword.set('')).pack(side='left')
        self.keyword.trace_add('write', self.filter_rows)
        self.book = ttk.Notebook(right)
        self.book.pack(fill='both', expand=True)
        self.views = {name: _table(self.book, name, cols) for name, cols in COLUMNS.items()}
        ttk.Label(right, text='未命中仅表示在可查历史中没有匹配记录。缺少控制限或数据不可用时不能判定。').pack(anchor='w', pady=(12, 0))
        for field in (self.product, self.start, self.end, self.lots, self.sheets):
            field.bind('<KeyRelease>', self.invalidate)
            for action in ('<<Paste>>', '<<Cut>>'):
                field.bind(action, lambda _: self.root.after_idle(self.invalidate))
        self.kind.bind('<<ComboboxSelected>>', self.invalidate)
        self.switch()

    @staticmethod
    def field(parent, label):
        ttk.Label(parent, text=label).pack(anchor='w', pady=(12, 4))
        entry = ttk.Entry(parent, width=28)
        entry.pack(fill='x')
        return entry

    def id_box(self, label):
        ttk.Label(self.manual, text=label).pack(anchor='w', pady=(10, 4))
        box = tk.Text(self.manual, width=27, height=4, wrap='word', relief='solid', borderwidth=1)
        box.pack(fill='x')
        return box

    def switch(self):
        for name, box in self.checks.items():
            disabled = ((self.section.current() == 0 and name.startswith('IQC_'))
                        or (self.section.current() == 1 and name == 'Q-Time'))
            box.configure(state='disabled' if disabled else 'normal')
        manual = self.mode.get() == '手动 ID'
        active, other = (self.manual, self.api) if manual else (self.api, self.manual)
        other.pack_forget()
        active.pack(fill='x', before=self.submit)
        self.book.tab(self.views['入库预警'].master, state='hidden' if manual else 'normal')
        for label in ('超规明细', '关联 ID'):
            self.views[label]['displaycolumns'] = tuple(
                c for c in COLUMNS[label] if not manual or c != '入库序号')
        self.clear()
        self.status.set('输入 Lot 或 Sheet ID' if manual else '选择入库范围，点击查询历史')

    def select_all(self):
        for variable in self.modules.values():
            variable.set(True)
        self.invalidate()

    def selected_modules(self) -> list[str]:
        return [name for name, selected in self.modules.items()
                if selected.get() and not self.checks[name].instate(['disabled'])]

    def invalidate(self, *_):
        if self.result is not None and self._submitted_key() != self.displayed:
            self.clear()
            self.status.set('条件已变化，请重新查询。')

    def clear(self):
        self.result = None
        self.rows = {}
        self.keyword.set('')
        self.scope.set('')
        self.save.configure(state='disabled')
        self.report_button.configure(state='disabled')
        self.book.select(0)

    def search(self):
        self.clear()
        selected = self.selected_modules()
        if not selected:
            self.status.set('请至少选择一个适用的追溯模块。')
            return
        all_selected = len(selected) == sum(not box.instate(['disabled']) for box in self.checks.values())
        args = dict(product=self.product.get().strip(), section=SECTIONS[self.section.current()],
                    modules=None if all_selected else selected)
        if self.mode.get() == '手动 ID':
            args.update(lots=re.findall(r'[^,，;；\s]+', self.lots.get('1.0', 'end')),
                        sheets=re.findall(r'[^,，;；\s]+', self.sheets.get('1.0', 'end')))
            if not (args['lots'] or args['sheets']):
                self.status.set('请填写至少一个 ID。')
                return
        else:
            args.update(from_yield=True, start_date=self.start.get().strip(), end_date=self.end.get().strip(),
                        kind=('', 'trend', 'lot')[self.kind.current()])
        self.status.set('正在查询已发布的超规记录…')
        self.submit.configure(state='disabled')
        self._poll(self.pool.submit(self.query, **args), self._submitted_key())

    def _submitted_key(self):
        return (self.mode.get(), self.section.current(), self.selected_modules(), self.product.get(), self.start.get(),
                self.end.get(), self.kind.current(), self.lots.get('1.0', 'end'), self.sheets.get('1.0', 'end'))

    def _poll(self, future, mode):
        if not future.done():
            self.root.after(100, self._poll, future, mode)
            return
        self.submit.configure(state='normal')
        if mode != self._submitted_key():
            self.status.set("条件已变化，请重新查询。")
            return
        try:
            result = future.result()
            self.render(result)
        except QueryError as exc:
            self.status.set(str(exc))
        except Exception:
            self.clear()
            self.status.set('查询未完成，请检查数据发布状态或稍后重试。')

    def filter_rows(self, *_):
        term = self.keyword.get().strip().casefold()
        for name, view in self.views.items():
            view.delete(*view.get_children())
            for row in self.rows.get(name, []):
                if term and not any(term in str(field).casefold() for field in row):
                    continue
                tag = 'hit' if row[2] == '命中' else 'gap' if row[2] in ('缺少控制限', '数据不可用') else ''
                view.insert('', 'end', values=row, tags=(tag,))

    def render(self, result):
        data = self.rows = tables(result)
        self.filter_rows()
        message = '查询结果' if result['complete'] else '部分结果，存在数据缺口'
        if 'traces' in result and not result['traces'] and result['yield_complete']:
            message = '未查到符合筛选条件的已公开有效入库预警'
        source_count = f"{len(data['入库预警'])} 条入库预警    " if 'traces' in result else ''
        total = sum(q['summary']['input_count'] for q in result['queries'])
        self.status.set(f"{message}    {source_count}{total} 个 ID    "
                        f"{len(data['超规明细'])} 条明细")
        products = dict.fromkeys(p for q in result['queries'] for p in q['meta']['products'])
        if not products and 'yield_filters' in result:
            products[result['yield_filters'].get('product', '全部已授权产品')] = None
        modules = dict.fromkeys(m for q in result['queries'] for m in q['meta']['modules'])
        label = '实际查询  ·  ' + ('、'.join(products) or '无关联产品')
        if modules:
            label += '    模块  ·  ' + '、'.join(modules)
        if 'period' in result:
            label += '    入库区间  [' + ', '.join(t[:10] for t in result['period']) + ')'
        if result.get('failed_sources'):
            label += '    缺少入库记录  ' + '、'.join(
                item['product'] + '/' + item['kind'] for item in result['failed_sources'])
        self.scope.set(label)
        self.displayed = self._submitted_key()
        self.result = result
        self.save.configure(state='normal')
        self.report_button.configure(state='normal')

    def export(self, *, report=False):
        suffix, label = ('.html', 'HTML') if report else ('.json', 'JSON')
        path = filedialog.asksaveasfilename(parent=self.root, defaultextension=suffix,
                                            filetypes=[(label, '*' + suffix)], initialfile='id-history' + suffix)
        if path:
            try:
                if report:
                    save_report(Path(path), html_report(self.result))
                else:
                    Path(path).write_text(json.dumps(self.result, ensure_ascii=False, indent=2, allow_nan=False),
                                          encoding='utf-8')
            except FileExistsError:
                self.status.set('报告文件已存在，请更换文件名。')
            except (OSError, ValueError):
                if report and Path(path).suffix.lower() != '.html':
                    self.status.set('请使用 .html 扩展名保存追溯报告。')
                    return
                self.status.set('保存失败，请检查目标文件是否可写。')

    def close(self):
        self.pool.shutdown(wait=False, cancel_futures=True)
        self.root.destroy()


if __name__ == '__main__':
    window = Window(tk.Tk())
    window.root.mainloop()
