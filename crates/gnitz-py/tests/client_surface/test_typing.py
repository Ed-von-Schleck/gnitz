"""The package's type information: the `py.typed` marker, the stub of the
compiled module, the annotations of the Python around it, and each exception
class being the one its module and name import.

The stub is written by hand and the extension it describes is compiled, so what
holds them together is here: every name, parameter and default of the stub is
compared against the built extension, and the package with a consumer's module
type-checks under ty with every warning an error.
"""

import ast
import builtins
import copy
import inspect
import pickle
import subprocess
import sys
from pathlib import Path

import gnitz
import pytest
from gnitz import _native

PACKAGE = Path(gnitz.__file__).parent
STUB = ast.parse((PACKAGE / "_native.pyi").read_text())

# Members the stub declares that the extension has no attribute for. A result's
# rows are of a `Row` subclass built per result, which carries the field names
# and one descriptor per column; the stub can only declare them on `Row`.
STUB_ONLY = {"Row.__getattr__", "Row._fields", "Row._keys"}

# Runtime names no stub declares: what every class or module has.
_IMPLICIT = set(vars(object)) - {"__new__"} | {
    "__module__",
    "__weakref__",
    "__all__",
    "__file__",
    "__loader__",
    "__name__",
    "__package__",
    "__spec__",
}

# The tp_flags bit of a type that can be subclassed.
_BASETYPE = 1 << 10


def test_the_package_is_marked_typed():
    assert (PACKAGE / "py.typed").is_file()
    assert (PACKAGE / "_native.pyi").is_file()


def _declared(body):
    """A stub module's or class's names: name → its function, class or annotated
    attribute."""
    out = {}
    for node in body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            out[node.name] = node
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            out[node.target.id] = node
    return out


STUB_CLASSES = {n: c for n, c in _declared(STUB.body).items() if isinstance(c, ast.ClassDef)}


def _decorators(node):
    return [d.id for d in node.decorator_list if isinstance(d, ast.Name)]


def _shown(sig, method):
    """A signature as `inspect` prints it, without the receiver of a method."""
    params = list(sig.parameters.values())
    return str(sig.replace(parameters=params[1:] if method else params))


def _stub_signature(fn, method):
    args = copy.deepcopy(fn.args)
    for a in (*args.posonlyargs, *args.args, *args.kwonlyargs, args.vararg, args.kwarg):
        if a is not None:
            a.annotation = None
    ns = {}
    exec(f"def f({ast.unparse(args)}): pass", ns)
    return _shown(inspect.signature(ns["f"]), method)


def _layout(cls):
    """The decorator a stub gives `cls`: `final` if it cannot be subclassed,
    `disjoint_base` if it adds an instance layout to its base's."""
    if not cls.__flags__ & _BASETYPE:
        return ["final"]
    return ["disjoint_base"] if cls.__basicsize__ != cls.__base__.__basicsize__ else []


def _problems(where, body, obj, seen):
    """What disagrees between the stub's `body` and `obj`, the module or a class
    of it. `seen` maps each runtime function to the first stub declaration of
    it, as the verbs are `_Client`'s at runtime and each client's in the stub,
    which is what gives them a return type: the two are held to the same
    parameters."""
    declared = _declared(body)
    problems = []
    subs = [c for c in STUB_CLASSES.values() if where.rstrip(".") in map(ast.unparse, c.bases)]
    for name in sorted(set(vars(obj)) - _IMPLICIT - declared.keys()):
        if not subs or not all(name in _declared(c.body) for c in subs):
            problems.append(f"{where}{name} is not in the stub")
    for name, node in declared.items():
        at = where + name
        if at in STUB_ONLY:
            continue
        if not hasattr(obj, name):
            problems.append(f"{at} is not present at runtime")
            continue
        value = inspect.getattr_static(obj, name)
        if isinstance(node, ast.ClassDef):
            bases = [ast.unparse(b) for b in node.bases]
            if bases != [b.__name__ for b in value.__bases__ if b is not object]:
                problems.append(f"{at}: stub bases {bases} != runtime {value.__bases__}")
            if [d for d in _decorators(node) if d in ("final", "disjoint_base")] != _layout(value):
                problems.append(f"{at}: stub {_decorators(node)} != runtime {_layout(value)}")
            problems += _problems(f"{at}.", node.body, value, seen)
        elif isinstance(node, ast.AnnAssign) or "property" in _decorators(node):
            if isinstance(obj, type):
                if not inspect.isdatadescriptor(value):
                    problems.append(f"{at} is not an attribute at runtime")
            elif not isinstance(value, getattr(builtins, ast.unparse(node.annotation))):
                problems.append(f"{at}: stub {ast.unparse(node.annotation)} != runtime {type(value).__name__}")
        elif inspect.isdatadescriptor(value):
            problems.append(f"{at} is an attribute at runtime")
        else:
            method = isinstance(obj, type)
            # A class's signature is its constructor's, without `cls`.
            runtime = (
                _shown(inspect.signature(obj), False) if name == "__new__" else _shown(inspect.signature(value), method)
            )
            stub = _stub_signature(node, method)
            if stub != runtime:
                problems.append(f"{at}: stub {stub} != runtime {runtime}")
            first, args = seen.setdefault(id(value), (at, ast.unparse(node.args)))
            if args != ast.unparse(node.args):
                problems.append(f"{at} ({ast.unparse(node.args)}) != {first} ({args}): one function at runtime")
    return problems


def test_the_stub_matches_the_extension():
    """Every name the extension module and each of its classes have is in the
    stub, and nothing else is; each function's parameters agree on names, kinds
    and defaults, each attribute is one, and each class agrees on its bases and
    its layout."""
    problems = _problems("", STUB.body, _native, {})
    stub_all = next(
        ast.literal_eval(n.value)
        for n in STUB.body
        if isinstance(n, ast.Assign) and [ast.unparse(t) for t in n.targets] == ["__all__"]
    )
    if set(stub_all) != set(_native.__all__):
        problems.append(f"__all__: stub {sorted(stub_all)} != runtime {sorted(_native.__all__)}")
    for at in sorted(STUB_ONLY):
        cls, name = at.split(".")
        if name not in _declared(STUB_CLASSES[cls].body) or hasattr(getattr(_native, cls), name):
            problems.append(f"{at} is no longer stub-only")
    assert problems == [], "\n".join(problems)


def test_the_package_type_checks():
    """The package, its stub, and a consumer's module, under the `[tool.ty]`
    settings of the project."""
    done = subprocess.run(
        [sys.executable, "-m", "ty", "check", "--python", sys.executable],
        cwd=PACKAGE.parents[1],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stdout + done.stderr


def test_a_generic_class_takes_a_parameter_at_runtime():
    """An annotation a consumer writes is evaluated."""
    assert _native.Txn[int].__origin__ is _native.Txn


@pytest.mark.parametrize(
    "cls", [getattr(gnitz, n) for n in gnitz.__all__ if n.endswith("Error")], ids=lambda c: c.__name__
)
def test_an_error_pickles_as_its_own_class(cls):
    """An exception pickles by its module and name — what a multiprocessing
    queue or a process pool sends."""
    again = pickle.loads(pickle.dumps(cls("relation 'x' not found")))
    assert type(again) is cls and again.args == ("relation 'x' not found",)
