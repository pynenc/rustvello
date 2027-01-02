"""``rustvello.pyi`` names what the compiled extension has: names, kinds, parameters and defaults.

Not compared, because the extension does not tell them: types, and the attributes of raised errors.
"""

from __future__ import annotations

import ast
import inspect
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

import rustvello.rustvello as extension
from rustvello import AppConfig, TaskConfig

STUB = ast.parse(Path(extension.__file__).with_name("rustvello.pyi").read_text())

# Every difference has its line here, with a reason. A line that is no longer true fails the test too.
ON_PURPOSE = {
    # What ``Rustvello.begin_wait`` and ``wait_for_end`` return. They have a name for type
    # checkers; nobody creates one.
    "OpenWait: only in the stub",
    "EndWait: only in the stub",
}


def _stub_parameters(function: ast.FunctionDef) -> list[inspect.Parameter]:
    """The parameters of a function of the stub, read from a function that is made of them."""
    same = ast.fix_missing_locations(ast.Expression(ast.Lambda(args=function.args, body=ast.Constant(None))))
    return list(inspect.signature(eval(compile(same, "rustvello.pyi", "eval"))).parameters.values())


def _same(stub: inspect.Parameter, real: inspect.Parameter) -> bool:
    """The same name, kind and default; ``...`` on either side stands for any default."""
    if (stub.name, stub.kind) != (real.name, real.kind):
        return False
    if inspect.Parameter.empty in (stub.default, real.default):
        return stub.default is real.default
    return stub.default == real.default or ... in (stub.default, real.default)


def _signature_differences(name: str, stub: list[inspect.Parameter], function: Any) -> Iterator[str]:
    real = list(inspect.signature(function).parameters.values())
    if stub[:1] and stub[0].name == "self":
        # A class is called without it.
        stub, real = stub[1:], real if inspect.isclass(function) else real[1:]
    if len(stub) != len(real) or not all(map(_same, stub, real)):
        in_stub, in_extension = (", ".join(map(str, parameters)) for parameters in (stub, real))
        yield f"{name}: ({in_stub}) in the stub, ({in_extension}) in the extension"


def _stub_kind(function: ast.FunctionDef) -> str:
    marks = {ast.unparse(mark) for mark in function.decorator_list}
    return "property" if "property" in marks else "static method" if "staticmethod" in marks else "method"


def _kind(member: object) -> str:
    if isinstance(member, staticmethod):
        return "static method"
    return "property" if inspect.isdatadescriptor(member) else "method"


def _setters(stub: ast.ClassDef) -> set[str]:
    functions = [item for item in stub.body if isinstance(item, ast.FunctionDef)]
    return {item.name for item in functions if f"{item.name}.setter" in map(ast.unparse, item.decorator_list)}


def _class_differences(name: str, stub: ast.ClassDef, real: type) -> Iterator[str]:
    bases = [base.__name__ for base in real.__bases__]
    if [ast.unparse(base) for base in stub.bases] != [base for base in bases if base != "object"]:
        yield f"{name}: its bases are {bases} in the extension"

    named: dict[str, ast.FunctionDef] = {}
    for item in stub.body:
        if isinstance(item, ast.FunctionDef):
            named.setdefault(item.name, item)  # the property, not its setter
    init = named.pop("__init__", None)
    if (init is None) != (real.__text_signature__ is None):
        yield f"{name}: can be created only in the {'extension' if init is None else 'stub'}"
    elif init is not None:
        yield from _signature_differences(name, _stub_parameters(init), real)

    members = vars(real)
    for member in named.keys() - members.keys():
        yield f"{name}.{member}: only in the stub"
    for member in members.keys() - named.keys():
        if not member.startswith("__"):
            yield f"{name}.{member}: only in the extension"
    for member in named.keys() & members.keys():
        kind = _stub_kind(named[member])
        if kind != _kind(members[member]):
            yield f"{name}.{member}: a {kind} in the stub, a {_kind(members[member])} in the extension"
        elif kind != "property" and not member.startswith("__"):
            yield from _signature_differences(
                f"{name}.{member}", _stub_parameters(named[member]), getattr(real, member)
            )


def _differences() -> Iterator[str]:
    stub = {item.name: item for item in STUB.body if isinstance(item, ast.ClassDef | ast.FunctionDef)}
    real = {name: value for name, value in vars(extension).items() if not name.startswith("_")}
    for name in stub.keys() - real.keys():
        yield f"{name}: only in the stub"
    for name in real.keys() - stub.keys():
        yield f"{name}: only in the extension"
    for name in stub.keys() & real.keys():
        item, value = stub[name], real[name]
        if isinstance(item, ast.ClassDef) != inspect.isclass(value):
            yield f"{name}: a class on one side only"
        elif isinstance(item, ast.ClassDef):
            yield from _class_differences(name, item, value)
        else:
            yield from _signature_differences(name, _stub_parameters(item), value)


def test_the_stub_names_what_the_extension_has() -> None:
    found, known = set(_differences()), ON_PURPOSE
    assert sorted(found - known) == [], "correct rustvello.pyi"
    assert sorted(known - found) == [], "no longer true: remove these lines from the list"


@pytest.mark.parametrize("config", [AppConfig(), TaskConfig()], ids=lambda config: type(config).__name__)
def test_the_stub_names_the_settings_that_can_be_changed(config: Any) -> None:
    stub = next(item for item in STUB.body if isinstance(item, ast.ClassDef) and item.name == type(config).__name__)
    changed = set()
    for name, member in vars(type(config)).items():
        if inspect.isdatadescriptor(member) and not name.startswith("__"):
            try:
                setattr(config, name, getattr(config, name))
            except AttributeError:
                continue
            changed.add(name)
    assert changed == _setters(stub)
