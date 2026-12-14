"""Switch platform for BESTIN"""

from __future__ import annotations

from homeassistant.components.switch import (
    DOMAIN as SWITCH_DOMAIN,
    SwitchEntity,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import STATE_ON, STATE_OFF
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import ServiceValidationError
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import CONF_VERSION, DOMAIN, NEW_SWITCH
from .device import BestinDevice
from .hub import BestinHub

DEVICE_ICON = {
    "outlet": "mdi:power-socket",
    "outlet:standbycut": "mdi:power-sleep",
    "doorlock": "mdi:door-closed",
    "electric": "mdi:power-socket",
    "electric:standbycut": "mdi:power-sleep",
    "gas": "mdi:valve",
    "cooktop": "mdi:stove",
}


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> bool:
    """Setup switch platform."""
    hub: BestinHub = BestinHub.get_hub(hass, entry)
    hub.entity_groups[SWITCH_DOMAIN] = set()

    @callback
    def async_add_switch(devices=None):
        if devices is None:
            devices = hub.api.get_devices_from_domain(SWITCH_DOMAIN)

        entities = [
            BestinSwitch(device, hub) 
            for device in devices 
            if device.unique_id not in hub.entity_groups[SWITCH_DOMAIN]
        ]

        if entities:
            async_add_entities(entities)

    entry.async_on_unload(
        async_dispatcher_connect(
            hass, hub.async_signal_new_device(NEW_SWITCH), async_add_switch
        )
    )
    async_add_switch()


class BestinSwitch(BestinDevice, SwitchEntity):
    """Defined the Switch."""
    TYPE = SWITCH_DOMAIN
    
    def __init__(self, device, hub: BestinHub):
        """Initialize the switch."""
        super().__init__(device, hub)
        self._attr_icon = DEVICE_ICON.get(self._device_info.device_type)
        self._version_exists = getattr(hub.api, CONF_VERSION, False)
        # 엘리베이터 호출과 공동현관은 button.py 로 옮겼어요.
        # Elevator calls and lobby doors moved to button.py.

    @property
    def is_on(self) -> bool:
        """Return true if switch is on."""
        return self._device_info.state
    
    @property
    def _close_only(self) -> bool:
        """BESTIN 3.0 가스밸브와 쿡탑은 잠그기(끄기)만 해요.

        BESTIN 3.0 gas valve and cooktop can only be closed (switched off),
        as is the convention for gas. 1.0/2.0 RS-485 keeps its old behaviour.
        """
        device_type = self._device_info.device_type
        if device_type == "cooktop":
            return True
        return device_type == "gas" and not self._version_exists and bool(
            getattr(self.hub.api, "v3_gas", False)
        )

    async def async_turn_on(self, **kwargs):
        """Turn on light."""
        if self._close_only:
            raise ServiceValidationError(
                translation_domain=DOMAIN, translation_key="gas_close_only"
            )
        if self._version_exists:
            if self._device_info.device_type == "gas":
                await self.enqueue_command("open")
            elif self._device_info.device_type == "electric:standbycut":
                await self.enqueue_command(switch="set")
            else:
                await self.enqueue_command(switch=STATE_ON)
        else:
            await self.enqueue_command(True)

    async def async_turn_off(self, **kwargs):
        """Turn off light."""
        if self._version_exists:
            if self._device_info.device_type == "gas":
                await self.enqueue_command("close")
            elif self._device_info.device_type == "electric:standbycut":
                await self.enqueue_command(switch="unset")
            else:
                await self.enqueue_command(switch=STATE_OFF)
        else:
            await self.enqueue_command(False)
