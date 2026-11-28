"""Lock: momentary door release via IXG MID 26021."""
from __future__ import annotations

import asyncio
import logging
from typing import Any

from homeassistant.components.lock import LockEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DOMAIN, SIGNAL_STATE_UPDATE
from .coordinator import AiphoneCoordinator

_LOGGER = logging.getLogger(__name__)

# The door relay auto-relocks after a few seconds; pad a little so HA's
# "unlocked" blip is visible without lying about the physical state.
RELOCK_AFTER_S = 5


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    coord: AiphoneCoordinator = hass.data[DOMAIN][entry.entry_id]
    async_add_entities([AiphoneDoorLock(coord)])


class AiphoneDoorLock(LockEntity):
    _attr_has_entity_name = True
    _attr_name = "Door"
    _attr_icon = "mdi:door"
    _attr_should_poll = False

    def __init__(self, coordinator: AiphoneCoordinator) -> None:
        self._coord = coordinator
        self._attr_unique_id = f"{coordinator.device_id}_door_lock"
        self._attr_device_info = coordinator.device_info
        self._is_locked = True
        self._is_unlocking = False
        self._relock_handle: asyncio.TimerHandle | None = None

    @property
    def is_locked(self) -> bool:
        return self._is_locked

    @property
    def is_unlocking(self) -> bool:
        return self._is_unlocking

    async def async_added_to_hass(self) -> None:
        self.async_on_remove(
            async_dispatcher_connect(self.hass, SIGNAL_STATE_UPDATE, self._on_update)
        )

    def _on_update(self) -> None:
        self.async_write_ha_state()

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        # Auto unlock never moves this entity's state; expose the request and
        # the gateway's 27021 reply so a release can still be confirmed in HA.
        return {
            "last_unlock_request": self._coord.last_unlock_request,
            "last_unlock_reply": self._coord.last_unlock_reply,
        }

    async def async_unlock(self, **kwargs: Any) -> None:
        self._coord.async_unlock_door()
        self._is_locked = False
        self._is_unlocking = True
        self.async_write_ha_state()
        if self._relock_handle is not None:
            self._relock_handle.cancel()
        self._relock_handle = self.hass.loop.call_later(
            RELOCK_AFTER_S, self._on_relock
        )

    async def async_lock(self, **kwargs: Any) -> None:
        # The unit auto-relocks; a manual lock command just clears HA's
        # transient unlocked state.
        if self._relock_handle is not None:
            self._relock_handle.cancel()
            self._relock_handle = None
        self._on_relock()

    def _on_relock(self) -> None:
        self._relock_handle = None
        self._is_locked = True
        self._is_unlocking = False
        self.async_write_ha_state()

    async def async_will_remove_from_hass(self) -> None:
        if self._relock_handle is not None:
            self._relock_handle.cancel()
            self._relock_handle = None
