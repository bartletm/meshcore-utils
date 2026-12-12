"""Validated position settings for the repeater USB collector."""

from decimal import Decimal

POSITION_COMMAND = "repeater-position"
AXES = {"latitude": 90, "longitude": 180}


class SettingError(Exception):
    pass


def validate_position(request):
    if not isinstance(request, dict) or set(request) - {*AXES, "advertise"}:
        raise ValueError("invalid repeater position fields")
    if not request:
        return {}
    if not AXES.keys() <= request.keys() or type(request.get("advertise", False)) is not bool:
        raise ValueError("writes require latitude and longitude")
    result = {}
    for field, limit in AXES.items():
        value = request[field]
        if type(value) not in (float, int) or not -limit <= value <= limit:
            raise ValueError(f"invalid {field}")
        decimal = Decimal(str(value))
        if decimal != decimal.quantize(Decimal("0.000001")):
            raise ValueError(f"{field} supports up to six decimal places")
        result[field] = float(decimal)
    return {**result, "advertise": request.get("advertise", False)}


def reply(radio, command):
    result = radio.settings_command(command)
    if result.status != "complete":
        raise SettingError(f"Repeater command failed ({result.status})")
    echoed = False
    for line in result.raw.decode("ascii", errors="replace").splitlines():
        clean = line.strip()
        if echoed and clean.startswith("->"):
            return clean[2:].strip().removeprefix(">").strip()
        if clean == command:
            echoed = True
    raise SettingError("Repeater reply did not match its command")


def read_position(radio):
    try:
        latitude = float(reply(radio, "get lat"))
        longitude = float(reply(radio, "get lon"))
    except ValueError as error:
        raise SettingError("Repeater returned an invalid coordinate") from error
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        raise SettingError("Repeater coordinate readback was out of range")
    return {"latitude": latitude, "longitude": longitude}


def near(left, right):
    # The CLI formats its readback as a single-precision float.
    return all(abs(left[key] - right[key]) <= 0.000005 for key in AXES)


def set_position(radio, coordinates):
    for axis, field in zip(("lat", "lon"), AXES):
        response = reply(radio, f"set {axis} {coordinates[field]:.6f}")
        if response != "OK":
            raise SettingError("Repeater rejected a coordinate")


def apply_position(radio, request):
    try:
        request = validate_position(request)
        policy = reply(radio, "gps advert")
        if request.get("advertise") and policy != "prefs":
            raise SettingError("A location advertisement requires the prefs location policy")
        original = read_position(radio)
        if request and not near(original, request):
            try:
                set_position(radio, request)
                current = read_position(radio)
                if not near(current, request):
                    raise SettingError("Repeater coordinate readback did not match")
            except SettingError:
                try:
                    radio.close()
                    radio.ready_at = 0
                    set_position(radio, original)
                    if not near(read_position(radio), original):
                        raise SettingError("Repeater rollback readback did not match")
                except SettingError as rollback:
                    raise SettingError("Coordinate update failed and rollback was not verified") from rollback
                raise SettingError("Coordinate update failed and original values were restored")
        else:
            current = original
        result = {**current, "advertisement_location_policy": policy, "advertisement_requested": False}
        if request.get("advertise"):
            if not reply(radio, "advert.zerohop").startswith("OK"):
                raise SettingError("Repeater did not acknowledge its local advertisement")
            result["advertisement_requested"] = True
        return "complete", result
    except (SettingError, ValueError) as error:
        return "rejected", {"error": str(error)}
