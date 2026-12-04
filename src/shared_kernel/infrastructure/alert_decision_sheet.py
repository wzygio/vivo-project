"""Maintain candidate rows and durable per-business-key decisions in one publication."""

from dataclasses import dataclass
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path

import pandas as pd

from src.shared_kernel.core.decoration_flags import parse_decoration_flag
from src.shared_kernel.core.decoration_revision import VERSION_SHEET, decision_revision, upload_revision
from src.shared_kernel.infrastructure.alert_workbook import SnapshotChangedError, edit_alert_workbook, workbook_bytes
from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.utils.excel_tools import read_uploaded_excel_sheet, read_workbook_sheets

OBSERVED_DATE = "_observed_date"
ELIGIBLE = "_alert_eligible"
HISTORY_FIELDS = ("Flag", OBSERVED_DATE, ELIGIBLE)

class AlertDecisionInvalid(ValueError):
    """An actionable error for the decision-workbook editor."""


@dataclass(frozen=True)
class AlertDecisionSheet:
    sheet: str
    keys: tuple[str, ...]
    event_date: str | None = None

    @property
    def candidates(self) -> str:
        return f'{self.sheet}候选'

    @property
    def decisions(self) -> str:
        return f'{self.sheet}决策'

    def _keys(self, frame: pd.DataFrame) -> pd.DataFrame:
        if not set(self.keys) <= set(frame):
            raise AlertDecisionInvalid('缺少用于匹配预警的业务列。')
        keys = frame.loc[:, list(self.keys)].copy()
        for name in self.keys:
            keys[name] = keys[name].map(_key_text)
        return keys

    def _ledger(self, sheets: dict, candidates: pd.DataFrame) -> pd.DataFrame:
        current = self._keys(candidates).drop_duplicates()
        if self.decisions not in sheets:
            if self.candidates in sheets:
                raise AlertDecisionInvalid('缺少已发布预警的决策工作表。')
            return current.assign(Flag=False)
        ledger = self._validate(sheets[self.decisions])
        new = ~pd.MultiIndex.from_frame(current).isin(pd.MultiIndex.from_frame(ledger[list(self.keys)]))
        return pd.concat([ledger, current.loc[new].assign(Flag=False)], ignore_index=True)

    def _validate(self, frame: pd.DataFrame) -> pd.DataFrame:
        if set(frame) != {*self.keys, 'Flag'} or not frame.columns.is_unique:
            raise AlertDecisionInvalid(f'请保留“{self.decisions}”工作表及下载的完整表头。')
        keys = self._keys(frame)
        if keys.duplicated().any():
            raise AlertDecisionInvalid('同一业务记录不能填写多行决定。')
        try:
            return keys.assign(Flag=frame['Flag'].map(parse_decoration_flag))
        except ValueError as exc:
            raise AlertDecisionInvalid('Flag 须填写 True、False 或 Delete。') from exc

    def released(self, candidates: pd.DataFrame, ledger: pd.DataFrame) -> pd.DataFrame:
        index = pd.MultiIndex.from_frame(self._keys(candidates))
        flags = ledger.set_index(list(self.keys))['Flag'].reindex(index)
        if flags.isna().any():
            raise AlertDecisionInvalid('候选记录缺少对应的预警决定。')
        return candidates.loc[flags.eq(False).to_numpy()].reset_index(drop=True)

    def _scoped_meta(self, sheets: dict) -> tuple[pd.DataFrame, pd.Series]:
        metadata = sheets['__meta__']
        selected = metadata.region.eq(self.sheet) if 'region' in metadata else pd.Series(True, index=metadata.index)
        if selected.sum() != 1:
            raise AlertDecisionInvalid('预警发布缺少此区域的时间范围。')
        return metadata, selected

    def _window(self, records: pd.DataFrame, scope) -> pd.Series:
        if records.empty:
            return pd.Series(False, index=records.index)
        if self.event_date is None:
            return records[OBSERVED_DATE].eq(_day(scope['as_of_date']))
        if self.event_date == 'period_end':
            return (records['period_start'].map(_day).eq(_day(scope['period_start']))
                    & records['period_end'].map(_day).eq(_day(scope['period_end'])))
        days = records[self.event_date].map(_day)
        start, end = _day(scope['start_date']), _day(scope['end_date'])
        return days.ge(start) & days.le(end)

    def _with_flags(
        self, records: pd.DataFrame, decisions: pd.DataFrame, *, default_flag: bool = False,
    ) -> pd.DataFrame:
        flags = decisions.set_index(list(self.keys))['Flag'].reindex(pd.MultiIndex.from_frame(self._keys(records)))
        return records.assign(Flag=flags.astype(object).where(flags.notna(), default_flag).to_numpy())

    def _history_decisions(self, history: pd.DataFrame) -> pd.DataFrame:
        ordered = history.sort_values(OBSERVED_DATE, kind='stable', na_position='first')
        ledger = self._keys(ordered).assign(Flag=ordered['Flag'])
        return self._validate(ledger.drop_duplicates(list(self.keys), keep='last'))

    def _public_history(self, history: pd.DataFrame, scope) -> pd.DataFrame:
        if not set(HISTORY_FIELDS) <= set(history):
            raise AlertDecisionInvalid('预警主表缺少时间或 Flag 列。')
        selected = self._window(history, scope) & history[ELIGIBLE].eq(True)
        visible = history.loc[selected]
        flags = visible['Flag'].map(parse_decoration_flag)
        return visible.loc[flags.eq(False)].drop(columns=list(HISTORY_FIELDS)).reset_index(drop=True)

    def migrate(self, sheets: dict, scope) -> bool:
        """Fold a legacy candidate and decision sheet into its business sheet."""
        if self.sheet not in sheets or ELIGIBLE in sheets[self.sheet]:
            return False
        existing = sheets.get(self.candidates, sheets[self.sheet])
        ledger = self._ledger(sheets, existing)
        observed = _day(scope.get('as_of_date') or scope.get('period_end') or scope.get('end_date'))
        observed_rows = self._with_flags(existing, ledger).assign(**{OBSERVED_DATE: observed, ELIGIBLE: True})
        known = pd.MultiIndex.from_frame(self._keys(existing))
        orphan = ~pd.MultiIndex.from_frame(ledger[list(self.keys)]).isin(known)
        if orphan.any():
            missing = ledger.loc[orphan].assign(**{OBSERVED_DATE: '', ELIGIBLE: False})
            observed_rows = pd.concat([observed_rows, missing], ignore_index=True)
        sheets[self.sheet] = observed_rows
        sheets.pop(self.candidates, None)
        sheets.pop(self.decisions, None)
        return True

    def publish(
        self, sheets: dict, candidates: pd.DataFrame, scope: dict[str, str], *, default_flag: bool = False,
    ) -> pd.DataFrame:
        if self.sheet in sheets and ELIGIBLE not in sheets[self.sheet] and '__meta__' in sheets:
            meta = sheets['__meta__']
            if 'region' in meta:
                meta = meta.loc[meta.region.eq(self.sheet)]
            if len(meta) == 1:
                self.migrate(sheets, meta.iloc[0])
            elif meta.empty and all(sheets.get(name, pd.DataFrame()).empty for name in
                                    (self.sheet, self.candidates, self.decisions)):
                self.migrate(sheets, scope)
            else:
                raise AlertDecisionInvalid('旧工作表缺少可核实的预警发布时间。')
        history = sheets.get(self.sheet, candidates.iloc[:0]).copy()
        if ELIGIBLE not in history:
            if not history.empty:
                raise AlertDecisionInvalid('旧工作表缺少可核实的预警发布时间。')
            history = candidates.iloc[:0].assign(Flag=False, **{OBSERVED_DATE: '', ELIGIBLE: False})
        ledger = self._history_decisions(history)
        observed = _day(scope.get('as_of_date') or scope.get('period_end') or scope.get('end_date'))
        incoming = self._with_flags(candidates, ledger, default_flag=default_flag).assign(
            **{OBSERVED_DATE: observed, ELIGIBLE: True},
        )
        current_window = self._window(history, scope)
        incoming_keys = pd.MultiIndex.from_frame(self._keys(incoming))
        existing_keys = pd.MultiIndex.from_frame(self._keys(history))
        replaced = existing_keys.isin(incoming_keys)
        if self.event_date is None:
            replaced &= current_window | history[OBSERVED_DATE].eq('')
        history.loc[current_window, ELIGIBLE] = False
        retained = history.loc[~replaced]
        if retained.empty:
            saved = incoming.reset_index(drop=True)
        elif incoming.empty:
            saved = retained.reset_index(drop=True)
        else:
            saved = pd.concat([retained, incoming], ignore_index=True)
        sheets[self.sheet] = saved
        return self._public_history(saved, scope)

    def read(self, sheets: dict, meta: pd.Series, *, verify_publication: bool = False) -> pd.DataFrame:
        """Display reflects direct decision edits; inspection also checks the committed count."""
        published = sheets[self.sheet]
        if ELIGIBLE in published:
            public = self._public_history(published, meta)
            if verify_publication and int(meta.alert_count) != len(public):
                raise ValueError('ALERT_PUBLICATION_COUNT_MISMATCH')
            return public
        if int(meta.alert_count) != len(published):
            raise ValueError('ALERT_PUBLICATION_COUNT_MISMATCH')
        old_format = pd.isna(meta.get('candidate_count')) or meta.get('candidate_count') == ''
        if self.candidates not in sheets and self.decisions not in sheets and old_format:
            return published
        candidates = sheets[self.candidates]
        if list(candidates) != list(published) or len(candidates) != int(meta.candidate_count):
            raise ValueError('ALERT_CANDIDATE_SCOPE_INVALID')
        ledger = self._validate(sheets[self.decisions])
        public = self.released(candidates, ledger)
        if verify_publication and len(public) != len(published):
            raise ValueError('ALERT_DECISION_COUNT_MISMATCH')
        return public

    def download(self, path: Path) -> tuple[bytes, str]:
        with publication_lock(path):
            if path.exists():
                version = sha256(path.read_bytes()).hexdigest()
                sheets = read_workbook_sheets(path, preserve_text=True)
            else:
                version, sheets = '', {}
            candidates = sheets.get(self.candidates, sheets.get(self.sheet, pd.DataFrame(columns=self.keys)))
            if ELIGIBLE in candidates:
                ledger = self._history_decisions(candidates)
                candidates = candidates.drop(columns=list(HISTORY_FIELDS))
            else:
                ledger = self._ledger(sheets, candidates)
            revision = decision_revision(self.sheet, ledger, self.keys, controls=('Flag',))
            return workbook_bytes({
                self.decisions: ledger, self.candidates: candidates,
                VERSION_SHEET: pd.DataFrame({'revision': [revision]}),
            }), version

    def apply_upload(self, path: Path, payload: memoryview | bytes, version: str) -> int:
        updates = self._validate(read_uploaded_excel_sheet(payload, sheet_name=self.decisions))
        revision = upload_revision(read_uploaded_excel_sheet(payload, sheet_name=VERSION_SHEET))
        with edit_alert_workbook(path, self.sheet, expected_digest=version, preserve_text=True) as sheets:
            if self.sheet not in sheets or '__meta__' not in sheets:
                raise AlertDecisionInvalid('请先生成预警结果后再维护决定。')
            candidates = sheets.get(self.candidates, sheets[self.sheet])
            if ELIGIBLE in candidates:
                self._apply_history_upload(sheets, candidates, updates, revision)
                return len(updates)
            ledger = self._ledger(sheets, candidates)
            current = decision_revision(self.sheet, ledger, self.keys, controls=('Flag',))
            if revision != current:
                raise SnapshotChangedError('决定版本已变化或缺失，请重新下载最新台账。')
            ledger = ledger.set_index(list(self.keys))
            flags = updates.set_index(list(self.keys))['Flag']
            if not flags.index.isin(ledger.index).all():
                raise AlertDecisionInvalid('上传包含台账中不存在的业务记录，请下载最新台账。')
            ledger['Flag'] = ledger['Flag'].astype(object)
            ledger.loc[flags.index, 'Flag'] = flags
            ledger = ledger.reset_index()
            public = self.released(candidates, ledger)
            sheets[self.candidates], sheets[self.decisions], sheets[self.sheet] = candidates, ledger, public
            metadata = sheets['__meta__']
            selected = metadata.region.eq(self.sheet) if 'region' in metadata else pd.Series(True, index=metadata.index)
            if selected.sum() != 1:
                raise AlertDecisionInvalid('请先生成本区域预警结果后再维护决定。')
            metadata.loc[selected, ['alert_count', 'candidate_count']] = [len(public), len(candidates)]
        return len(updates)

    def _apply_history_upload(self, sheets: dict, history: pd.DataFrame, updates: pd.DataFrame, revision: str | None) -> None:
        ledger = self._history_decisions(history)
        current = decision_revision(self.sheet, ledger, self.keys, controls=('Flag',))
        if revision != current:
            raise SnapshotChangedError('决定版本已变化或缺失，请重新下载最新台账。')
        edits = updates.set_index(list(self.keys))['Flag']
        if not edits.index.isin(pd.MultiIndex.from_frame(ledger[list(self.keys)])).all():
            raise AlertDecisionInvalid('上传包含台账中不存在的业务记录，请下载最新台账。')
        indexes = pd.MultiIndex.from_frame(self._keys(history))
        changed = indexes.isin(edits.index)
        updated = history.copy()
        updated['Flag'] = updated['Flag'].astype(object)
        updated.loc[changed, 'Flag'] = edits.reindex(indexes[changed]).to_numpy()
        metadata, selected = self._scoped_meta(sheets)
        public = self._public_history(updated, metadata.loc[selected].iloc[0])
        metadata.loc[selected, 'alert_count'] = len(public)
        sheets[self.sheet] = updated


def _key_text(value: object) -> str:
    if pd.isna(value):
        return ''
    if isinstance(value, (datetime, date)):
        stamp = pd.Timestamp(value).round('ms')
        return str(stamp.date()) if stamp == stamp.normalize() else str(stamp)
    return str(value).strip()


def _day(value: object) -> str:
    timestamp = pd.to_datetime(value, errors='coerce')
    if pd.isna(timestamp):
        return ''
    if timestamp.tzinfo is not None:
        timestamp = timestamp.tz_convert('Asia/Shanghai')
    return timestamp.date().isoformat()
