from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(slots=True)
class _SubscriptionEntry:
    count: int = 0
    clients: set[str] = field(default_factory=set)


class RealtimeSubscriptionManager:
    def __init__(self) -> None:
        self._entries: dict[tuple[str, str, str, str], _SubscriptionEntry] = {}

    def subscribe(
        self,
        *,
        channel_id: str,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
        client_id: str | None,
    ) -> tuple[list[str], list[str]]:
        added_symbols: set[str] = set()
        added_data_types: set[str] = set()

        for symbol in symbols:
            for data_type in data_types:
                key = (channel_id, exchange, symbol, data_type)
                entry = self._entries.get(key)
                if entry is None:
                    entry = _SubscriptionEntry()
                    self._entries[key] = entry

                was_active = entry.count > 0
                if client_id is not None:
                    if client_id in entry.clients:
                        continue
                    entry.clients.add(client_id)
                    entry.count = len(entry.clients)
                else:
                    entry.count += 1

                if not was_active and entry.count > 0:
                    added_symbols.add(symbol)
                    added_data_types.add(data_type)

        return sorted(added_symbols), sorted(added_data_types)

    def unsubscribe(
        self,
        *,
        channel_id: str,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
        client_id: str | None,
    ) -> tuple[list[str], list[str]]:
        removed_symbols: set[str] = set()
        removed_data_types: set[str] = set()

        for symbol in symbols:
            for data_type in data_types:
                key = (channel_id, exchange, symbol, data_type)
                entry = self._entries.get(key)
                if entry is None:
                    continue

                was_active = entry.count > 0
                if client_id is not None:
                    if client_id not in entry.clients:
                        continue
                    entry.clients.remove(client_id)
                    entry.count = len(entry.clients)
                else:
                    entry.count = max(entry.count - 1, 0)

                if entry.count <= 0:
                    self._entries.pop(key, None)

                if was_active and key not in self._entries:
                    removed_symbols.add(symbol)
                    removed_data_types.add(data_type)

        return sorted(removed_symbols), sorted(removed_data_types)

    def snapshot_for_channel(self, channel_id: str) -> dict[str, tuple[list[str], list[str]]]:
        per_exchange_symbols: dict[str, set[str]] = {}
        per_exchange_data_types: dict[str, set[str]] = {}

        for key, entry in self._entries.items():
            entry_channel_id, exchange, symbol, data_type = key
            if entry_channel_id != channel_id or entry.count <= 0:
                continue

            if exchange not in per_exchange_symbols:
                per_exchange_symbols[exchange] = set()
                per_exchange_data_types[exchange] = set()

            per_exchange_symbols[exchange].add(symbol)
            per_exchange_data_types[exchange].add(data_type)

        result: dict[str, tuple[list[str], list[str]]] = {}
        for exchange, symbols in per_exchange_symbols.items():
            result[exchange] = (sorted(symbols), sorted(per_exchange_data_types[exchange]))
        return result

    @property
    def active_entries(self) -> int:
        return len(self._entries)

