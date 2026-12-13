from types import ModuleType

import pytest

import pyield as yd


def _namespaces_publicos() -> dict[str, ModuleType]:
    """Percorre os `__all__` a partir da raiz e reúne os módulos públicos."""
    encontrados = {yd.__name__: yd}
    pendentes = [yd]
    while pendentes:
        modulo = pendentes.pop()
        for nome in modulo.__all__:
            membro = getattr(modulo, nome)
            if isinstance(membro, ModuleType) and membro.__name__ not in encontrados:
                encontrados[membro.__name__] = membro
                pendentes.append(membro)
    return encontrados


_NAMESPACES = _namespaces_publicos()


@pytest.mark.parametrize("nome", sorted(_NAMESPACES))
def test_namespace_lista_apenas_membros_publicos(nome):
    modulo = _NAMESPACES[nome]
    listados = {membro for membro in dir(modulo) if not membro.startswith("_")}
    publicos = {membro for membro in modulo.__all__ if not membro.startswith("_")}
    assert listados == publicos
    assert all(hasattr(modulo, membro) for membro in modulo.__all__)
