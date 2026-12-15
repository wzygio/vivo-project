"""Public event coverage and the ordered factory set shared across delivery channels."""
from types import MappingProxyType

SUPPORTED_EVENTS = MappingProxyType({
    'SPC': ('OOS', 'OOC', 'CPK', 'CPM'),
    'CTQ': ('OOS', 'OOC'), 'AOI_TT': ('OOS', 'OOC'), 'AOI_RS': ('OOS', 'OOC'),
    'Yield': ('OOS',), 'Q-Time': ('OOS',),
})
PUBLIC_DOMAINS = tuple(SUPPORTED_EVENTS)
FACTORIES = ("ARRAY", "OLED", "TP")
