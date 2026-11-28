"""Switches: auto answer and one-shot auto unlock on a door ring."""
from __future__ import annotations

from homeassistant.components.switch import SwitchEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import STATE_ON
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity

from .const import DOMAIN
from .coordinator import AiphoneCoordinator


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    coord: AiphoneCoordinator = hass.data[DOMAIN][entry.entry_id]
    async_add_entities(
        [
            AiphoneAutoAnswerSwitch(coord),
            AiphoneAutoUnlockSwitch(coord),
        ]
    )


class _AiphoneAutoSwitch(SwitchEntity, RestoreEntity):
    _attr_has_entity_name = True
    _attr_should_poll = False

    def __init__(self, coordinator: AiphoneCoordinator) -> None:
        self._coord = coordinator
        self._attr_device_info = coordinator.device_info

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        last = await self.async_get_last_state()
        if last is not None and last.state == STATE_ON:
            self._apply(True)

    @property
    def is_on(self) -> bool:
        return self._is_enabled()

    async def async_turn_on(self, **kwargs) -> None:
        self._apply(True)
        self.async_write_ha_state()

    async def async_turn_off(self, **kwargs) -> None:
        self._apply(False)
        self.async_write_ha_state()

    def _apply(self, enabled: bool) -> None:
        raise NotImplementedError

    def _is_enabled(self) -> bool:
        raise NotImplementedError


class AiphoneAutoAnswerSwitch(_AiphoneAutoSwitch):
    """Answer a ringing door call automatically."""

    _attr_name = "Auto answer"
    _attr_icon = "mdi:phone-incoming"

    def __init__(self, coordinator: AiphoneCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.device_id}_auto_answer"

    def _apply(self, enabled: bool) -> None:
        self._coord.set_auto_answer(enabled)

    def _is_enabled(self) -> bool:
        return self._coord.auto_answer_enabled


class AiphoneAutoUnlockSwitch(_AiphoneAutoSwitch):
    """Release the door once per ring (no lock command is ever sent)."""

    _attr_name = "Auto unlock"
    _attr_icon = "mdi:door-open"

    def __init__(self, coordinator: AiphoneCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.device_id}_auto_unlock"

    def _apply(self, enabled: bool) -> None:
        self._coord.set_auto_unlock(enabled)

    def _is_enabled(self) -> bool:
        return self._coord.auto_unlock_enabled
