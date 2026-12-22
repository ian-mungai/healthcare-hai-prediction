"""The web interfaces the host offers agree across the Terraform, ``open_ui``, the project policy and the README.

The README no longer holds a port table. Its Usage section (``## Usage``) ends with the subsection ``### Web interfaces``, which names three scripts:
``bash scripts/open_ui.sh --list`` (the Service, Port and Health path of each web interface), ``bash scripts/host.sh start`` and
``bash scripts/open_ui.sh <name>``. The ports and health paths come from one source, the Terraform,
through ``scripts/infrastructure/web_ui_terraform.py``, which ``open_ui`` reads too. A new web page is one entry in the ``web_ui_forwards`` map of
``infra/iam/web_ui_forwards.tf`` and one entry in ``WEB_INTERFACES`` below (the reviewed statement of which service containers are web pages), and ``open_ui``
needs no change. This check compares:

- The documents (the map and the OpenMetadata document) are exactly the reviewed web interfaces, and each document's fixed port is a port that the reviewed
  service container declares in a port mapping (or the OpenSearch setting).
- The health path ``open_ui --list`` shows for a port is the path the container health check calls on that port, or "None" when it calls none.
- No document forwards a port of ``infra/services`` that belongs to another container, so a port without a web page cannot be forwarded.
- Each optional service is gated in ``main.tf`` by a switch with a literal ``true`` or ``false`` default. The default is the Terraform's to set (the live stack
  settings are the Terraform defaults), so the check does not fix its value. Only the services in ``ALWAYS_ON`` have no switch.
- The project policy allows exactly the documents plus each older document (the on-demand catalog task's). The Terraform defines each older document. Its
  fixed port is the port of a document. The generic port forward document is never allowed.
- The README states no default of a switch that differs from the Terraform's (it states none today).
- The README is read through markdown-it-py, as Markdown renders it. Usage is the level 2 heading "Usage" up to the next level 2 heading. Its last level 3
  subsection has the visible text "Web interfaces". Markup in a heading or a table cell does not count, because every comparison reads the rendered text.
  The markdown-it renderer makes the HTML of each heading and cell. The standard library HTML parser reads its text. In a heading only plain inline
  formatting joins the text on its two sides. Every other tag in a heading separates words. A table cell is a Port cell when it reads "Port" with its
  tags removed or with its tags as spaces. The port check removes every tag of a cell and splits the text only at printable ASCII characters that are
  no digits. Every character with a digit value reads as that digit and every other character is dropped, so 80<b>80</b> shows 8080. A cell shows a
  port when one piece holds the port's digits. A longer number such as 18080 and a number that touches a unit or a version letter, such as 8080ms, are
  reported too. A real count has a thousands separator, such as 8,080.
  The section shows the three commands and names only web interfaces that exist. It holds no table, no port number and no ``aws`` line.
  The scripts it names exist. No README table, with or without leading pipes, has a ``Port`` cell or a cell with a web interface port.
  The scripts themselves are tested in ``tests/test_open_ui.py`` and ``tests/test_script_entry_points.py``.

It does not read a bind address from the Terraform. Ports opened by a process inside a container without a port mapping, except the OpenSearch one, are not
visible to it.
"""

from __future__ import annotations

import re
import sys
import unicodedata
from collections.abc import Callable
from html.parser import HTMLParser
from pathlib import Path

from markdown_it import MarkdownIt
from markdown_it.token import Token

from scripts.infrastructure.open_ui import interface_rows
from scripts.infrastructure.web_ui_terraform import forward_documents, health_path, terraform_listeners, terraform_text
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
POLICIES = ROOT / "infra" / "iam" / "policies"
SECTION = "### Web interfaces"
SECTION_TITLE = "Web interfaces"
USAGE_TITLE = "Usage"
# The parser of tests/test_readme_commands.py, with the GitHub Flavored Markdown table rule that the README tables need.
PARSER = MarkdownIt("commonmark").enable("table")
GENERIC_DOCUMENT = "AWS-StartPortForwardingSession"
CATALOG_FORWARD = ROOT / "infra" / "iam" / "openmetadata.tf"
# The reviewed web pages: the name that opens each one and the service of main.tf and the container that run it.
WEB_INTERFACES = {
    "airflow": ("airflow_apiserver", "airflow_apiserver"),
    "openmetadata": ("openmetadata", "openmetadata_server"),
    "mlflow": ("mlflow", "mlflow"),
    "streamlit": ("streamlit", "streamlit"),
    "grafana": ("monitoring", "grafana"),
    "prometheus": ("monitoring", "prometheus"),
    "evidently_ui": ("evidently_ui", "evidently_ui"),
}
ALWAYS_ON = {"airflow_apiserver"}
# A README sentence that gives the default of a service switch: "`monitoring_enabled` defaults to `false`" or "monitoring_enabled is off by default".
# Only default wording counts: "is false" alone describes a configured value, not the default.
SWITCH_CLAIM = re.compile(r"`?\b(\w+_enabled)\b`?\s+(?:defaults to\s+`?(true|false|on|off)\b`?|is\s+`?(true|false|on|off)\b`?\s+by default)")
OPEN_COMMAND = re.compile(r"^\s*bash scripts/open_ui\.sh (\S+)$", re.MULTILINE)
HOST_COMMAND = "bash scripts/host.sh start"
LIST_COMMAND = "bash scripts/open_ui.sh --list"
SCRIPTS = ("scripts/open_ui.sh", "scripts/host.sh", "scripts/infrastructure/open_ui.py", "scripts/infrastructure/web_ui_terraform.py")


# Only a printable ASCII character that is no digit separates two numbers of a table cell. Every other character joins them.
NUMBER_SEPARATOR = re.compile(r"[ -/:-~]")
# The HTML tags of plain inline text formatting, for headings only. Text on both sides of one of them reads as one word, as the browser shows it.
# Every other tag (a line break, a block, an image, an embedded element or an unknown tag) becomes one space in a heading's visible text.
# Table cells use no tag list (see ``cell_readings`` and ``shown_ports``).
JOINING_TAGS = frozenset(
    {
        "a",
        "abbr",
        "b",
        "bdi",
        "bdo",
        "cite",
        "code",
        "data",
        "del",
        "dfn",
        "em",
        "i",
        "ins",
        "kbd",
        "mark",
        "q",
        "s",
        "samp",
        "small",
        "span",
        "strong",
        "sub",
        "sup",
        "time",
        "u",
        "var",
        "wbr",
    }
)


class TextReader(HTMLParser):
    """Collects the text of rendered HTML. ``tag_text`` gives the text that each start or end tag becomes. Character references are decoded."""

    def __init__(self, tag_text: Callable[[str], str]) -> None:
        super().__init__(convert_charrefs=True)
        self.tag_text = tag_text
        self.parts: list[str] = []

    def handle_data(self, data: str) -> None:
        self.parts.append(data)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.parts.append(self.tag_text(tag))

    def handle_endtag(self, tag: str) -> None:
        self.parts.append(self.tag_text(tag))


def rendered_text(inline_token: Token, tag_text: Callable[[str], str]) -> str:
    """Return the text of an inline token with each tag read as ``tag_text`` gives it and whitespace as rendered.

    The project's markdown-it renderer makes the HTML. The standard library HTML parser then reads its text.
    """
    reader = TextReader(tag_text)
    reader.feed(PARSER.renderer.render(inline_token.children or [], PARSER.options, {}))
    reader.close()
    return "".join(reader.parts)


def read_text(inline_token: Token, tag_text: Callable[[str], str]) -> str:
    """Return ``rendered_text`` with all whitespace collapsed to single spaces and outer space stripped."""
    return " ".join(rendered_text(inline_token, tag_text).split())


def visible_text(inline_token: Token) -> str:
    """Return the text that Markdown shows for a heading: each tag outside ``JOINING_TAGS`` becomes one space, so an image or a line break between two
    words keeps them apart."""
    return read_text(inline_token, lambda tag: "" if tag in JOINING_TAGS else " ")


def cell_readings(inline_token: Token) -> tuple[str, str]:
    """Return two readings of a table cell for the Port header check. The first has every tag removed. The second has every tag as one space."""
    return read_text(inline_token, lambda _: ""), read_text(inline_token, lambda _: " ")


def shown_numbers(inline_token: Token) -> list[str]:
    """Return the digits of each piece of a table cell between two ``NUMBER_SEPARATOR`` characters, with every tag and every other character dropped."""
    pieces = NUMBER_SEPARATOR.split(rendered_text(inline_token, lambda _: ""))
    return ["".join(str(value) for character in piece if (value := unicodedata.digit(character, None)) is not None) for piece in pieces]


def shown_ports(inline_token: Token, documents: dict[str, int]) -> list[int]:
    """Return the web interface ports whose digits stand in one number of a table cell, in order."""
    numbers = shown_numbers(inline_token)
    return sorted({port for port in documents.values() if any(str(port) in number for number in numbers)})


def headings(tokens: list[Token]) -> list[tuple[int, str, int]]:
    """Each heading as Markdown renders it: (level, visible text, index of its first source line), in document order.

    A line inside a code block is no heading.
    """
    return [
        (int(token.tag[1]), visible_text(tokens[index + 1]), token.map[0])
        for index, token in enumerate(tokens)
        if token.type == "heading_open" and token.map is not None
    ]


def section_span(readme: str) -> tuple[int, int, bool] | None:
    """Find the ``### Web interfaces`` subsection of Usage through the parser's token map. Return None when Usage has none.

    Return its heading line index, the index of the line after its text and whether it is the last subsection.
    Usage is the level 2 heading "Usage" up to the next level 2 heading. Its subsections are the level 3 headings in that range.
    The subsection is the level 3 heading whose visible text is "Web interfaces". Markup in the heading does not count.
    Its text runs from the line after that heading to the next heading of level 2 or 3. Otherwise it runs to the end of Usage.
    """
    found = headings(PARSER.parse(readme))
    usage = next((position for position, (level, text, _) in enumerate(found) if level == 2 and text == USAGE_TITLE), None)
    if usage is None:
        return None
    usage_end = next((line for level, _, line in found[usage + 1 :] if level == 2), len(readme.splitlines()))
    subsections = [(text, line) for level, text, line in found[usage + 1 :] if level == 3 and line < usage_end]
    matching = [position for position, (text, _) in enumerate(subsections) if text == SECTION_TITLE]
    if not matching:
        return None
    position = matching[0]
    last = position == len(subsections) - 1
    return subsections[position][1], usage_end if last else subsections[position + 1][1], last


def readme_section(readme: str) -> tuple[str, bool]:
    """Return the text of the ``### Web interfaces`` subsection and whether it is the last subsection of Usage.

    Return ("", False) when Usage has none.
    """
    span = section_span(readme)
    if span is None:
        return "", False
    heading, end, last = span
    return "".join(readme.splitlines(keepends=True)[heading + 1 : end]), last


def holds_table(text: str) -> bool:
    """Whether Markdown renders a table anywhere in ``text``, with or without leading pipes."""
    return any(token.type == "table_open" for token in PARSER.parse(text))


def port_table_problems(readme: str, documents: dict[str, int]) -> list[str]:
    """Return a message for each README table cell that is a Port cell and for each web interface port that a cell shows."""
    source = "The ports and health paths come from 'bash scripts/open_ui.sh --list'"
    tokens = PARSER.parse(readme)
    found: list[str] = []
    for index, token in enumerate(tokens):
        if token.type not in ("th_open", "td_open"):
            continue
        cell = tokens[index + 1]
        place = f"the README holds a port table: line {cell.map[0] + 1 if cell.map else 'unknown'}: the cell {cell.content!r}"
        if any(reading.lower() == "port" for reading in cell_readings(cell)):
            found.append(f"{place} is a Port cell. {source}")
        found += [
            f"{place} shows the port {port}. {source}. Write a real count with a thousands separator, such as {port:,}" for port in shown_ports(cell, documents)
        ]
    return found


def older_documents() -> dict[str, int]:
    """The key and fixed host port of each older forward document that is not in the ``web_ui_forwards`` map: the on-demand catalog task's."""
    text = CATALOG_FORWARD.read_text()
    found: dict[str, int] = {}
    for name, body in re.findall(
        r'resource "aws_ssm_document" "\w+" \{(?=.*?name\s*=\s*format\(local\.platform_name, "(\w+)_forward"\))(.*?)\n\}\n', text, re.DOTALL
    ):
        port = re.search(r'properties = \{.*?portNumber\s*=\s*"(\d+)"', body, re.DOTALL)
        check(port is not None, f"the older forward document {name} has no fixed port")
        if port:
            found[name] = int(port.group(1))
    return found


def policy_documents() -> set[str]:
    """The keys of the forward documents the project policy allows, and the generic document if it names it."""
    text = (POLICIES / "healthcare_hai_prediction_ssm_policy.json").read_text()
    found = set(re.findall(r"document/\$\{PROJECT_NAME\}_(\w+)_forward_\$\{ENVIRONMENT\}", text))
    return found | ({GENERIC_DOCUMENT} if GENERIC_DOCUMENT in text else set())


def switch_gates(main_text: str, texts: dict[str, str]) -> dict[str, str]:
    """The variable that gates each optional service key in main.tf."""
    gates = dict(re.findall(r"for key, service in \{\s+(\w+) = \{.*?\} : key => service if (\S+)\n", main_text, re.DOTALL))
    for key, gate in gates.items():
        if gate.startswith("local."):
            alias = next(
                (found for text in texts.values() if (found := re.search(rf"^\s*{gate.removeprefix('local.')}\s*=\s*(var\.\w+)", text, re.MULTILINE))), None
            )
            gates[key] = alias.group(1) if alias else gate
    return {key: gate.removeprefix("var.") for key, gate in gates.items()}


def variable_default(name: str, texts: dict[str, str]) -> str | None:
    for text in texts.values():
        block = re.search(rf'variable "{name}" \{{(.*?)\n\}}', text, re.DOTALL)
        if block:
            body = re.sub(r"/\*.*?\*/", " ", block.group(1), flags=re.DOTALL)
            body = re.sub(r"(?:#|//).*$", "", body, flags=re.MULTILINE)
            default = re.search(r"^\s*default\s*=\s*(.*?)\s*$", body, re.MULTILINE)
            return default.group(1) if default else None
    return None


class Sources:
    """Everything the source checks read, so a case can plant a defect in one part."""

    def __init__(self) -> None:
        self.texts = terraform_text()
        self.listeners, self.owners = terraform_listeners(self.texts)
        self.documents = forward_documents()
        self.gates = switch_gates(self.texts["main.tf"], self.texts)
        self.defaults = {gate: variable_default(gate, self.texts) for gate in self.gates.values()}
        self.older = older_documents()
        self.allowed = policy_documents()
        self.rows = interface_rows(self.documents, self.listeners)


def source_problems(sources: Sources) -> list[str]:
    """Every difference between the Terraform, the list ``open_ui`` prints and the project policy, as messages."""
    found: list[str] = []
    documents, listeners = sources.documents, sources.listeners
    if set(documents) != set(WEB_INTERFACES):
        found.append(f"the documents {sorted(documents)} differ from the reviewed web interfaces {sorted(WEB_INTERFACES)}")
    for name, port in sorted(documents.items()):
        if name not in WEB_INTERFACES:
            continue
        service, container = WEB_INTERFACES[name]
        key = (service, container, port, "tcp")
        if key not in listeners:
            found.append(f"the document {name} forwards port {port} but the Terraform declares no such port for {service} {container}")
            continue
        try:
            by_port = health_path(port, listeners)
        except ValueError as error:
            found.append(f"{name}: {error}")
            continue
        if by_port != listeners[key].get(port):
            found.append(f"{name}: the health path by port {by_port} differs from the container's health check {listeners[key].get(port)}")
        shown = next((row for row in sources.rows if row[0] == name), None)
        expected = (name, str(port), listeners[key].get(port) or "None")
        if shown != expected:
            found.append(f"{name}: the list shows {shown} but the Terraform gives {expected}: health path")
        gate = sources.gates.get(service)
        if gate is None:
            if service not in ALWAYS_ON:
                found.append(f"{name}: the service {service} has no gate in main.tf, and only {sorted(ALWAYS_ON)} may have none")
        elif variable_default(gate, sources.texts) not in ("true", "false"):
            found.append(f"{name}: the switch {gate} must have a literal true or false default")
    web_ports = {documents.get(name) for name in WEB_INTERFACES}
    internal = {key[2] for key in listeners} - web_ports
    for name, port in sorted(documents.items()):
        if port in internal:
            found.append(f"the document {name} forwards port {port}, which is a service port without a web page")
    for name, port in sorted(sources.older.items()):
        if port not in documents.values():
            found.append(f"the older document {name} forwards port {port}, which is the port of no web interface document")
    expected_policy = set(documents) | set(sources.older)
    if sources.allowed != expected_policy:
        found.append(f"the project policy allows the documents {sorted(sources.allowed)} but the Terraform defines {sorted(expected_policy)}")
    return found


def readme_problems(readme: str, documents: dict[str, int], defaults: dict[str, str | None]) -> list[str]:
    """Every difference between the README and the scripts, web interfaces and switch defaults of the Terraform, as messages."""
    found: list[str] = []
    for switch, stated, by_default in SWITCH_CLAIM.findall(readme):
        claimed = stated or by_default
        shown = {"on": "true", "off": "false"}.get(claimed, claimed)
        if switch in defaults and defaults[switch] != shown:
            found.append(f"the README says the switch {switch} defaults to {claimed} but the Terraform default is {defaults[switch]}")
    found += port_table_problems(readme, documents)
    section, last = readme_section(readme)
    if not section:
        return [*found, f"README.md has no {SECTION!r} subsection in its Usage section"]
    if not last:
        found.append(f"the {SECTION!r} subsection must be the last subsection of Usage")
    for command in (HOST_COMMAND, LIST_COMMAND):
        if command not in section:
            found.append(f"the section must show {command!r}")
    opened = [name for name in OPEN_COMMAND.findall(section) if name != "--list"]
    if not opened:
        found.append("the section must show one 'bash scripts/open_ui.sh <name>' command")
    found += [f"the command opens {name!r}, which is not a web interface of the Terraform" for name in opened if name not in documents]
    if holds_table(section):
        found.append("the section holds a table: the ports and health paths come from 'bash scripts/open_ui.sh --list'")
    found += [
        f"the section names the port {port} of {name}: the port comes from the list"
        for name, port in sorted(documents.items())
        if re.search(rf"\b{port}\b", section)
    ]
    found += [f"the command {line!r} must be a script command: bash scripts/open_ui.sh <name>" for line in re.findall(r"^\s*(aws\b.*)$", section, re.MULTILINE)]
    if re.search(r"<[A-Za-z_]+>", section):
        found.append("the section holds a placeholder")
    if GENERIC_DOCUMENT in section:
        found.append(f"the README names the generic document {GENERIC_DOCUMENT}, which the project user may not start")
    found += [f"the script {script} does not exist" for script in SCRIPTS if not (ROOT / script).is_file()]
    return found


def test_the_terraform_the_list_and_the_policy_agree() -> None:
    differences = source_problems(Sources())
    check(not differences, "the web interface sources differ:\n" + "\n".join(differences))


def test_the_readme_names_the_scripts_and_holds_no_port_table() -> None:
    differences = readme_problems((ROOT / "README.md").read_text(), forward_documents(), Sources().defaults)
    check(not differences, "README.md differs from the web interface scripts:\n" + "\n".join(differences))


def planted(sources: Sources, change: str) -> Sources:
    """The real sources with one planted defect."""
    web_services = {service for service, _ in WEB_INTERFACES.values()}
    if change == "a wrong port":
        sources.documents["grafana"] = 3002
    elif change == "a wrong container":
        sources.documents["airflow"] = next(port for service, _, port, _ in sorted(sources.listeners) if service == "mlflow")
    elif change == "a missing document":
        del sources.documents["prometheus"]
    elif change == "a document for an internal port":
        sources.documents["internal"] = next(key[2] for key in sorted(sources.listeners) if key[0] not in web_services)
    elif change == "a wrong health path":
        sources.rows = [(name, port, "/api/ready" if name == "grafana" else path) for name, port, path in sources.rows]
    elif change == "a switch without a default":
        sources.texts = {
            name: re.sub(r'(variable "monitoring_enabled" \{.*?)\n\s*default\s*=\s*\w+', r"\1", text, count=1, flags=re.DOTALL)
            for name, text in sources.texts.items()
        }
    elif change == "a conditional default":
        sources.texts = {
            name: re.sub(r'(variable "monitoring_enabled" \{.*?\n\s*default\s*=\s*)\w+', r"\1true ? false : true", text, count=1, flags=re.DOTALL)
            for name, text in sources.texts.items()
        }
    elif change == "a commented conditional default":
        sources.texts = {
            name: re.sub(
                r'(variable "monitoring_enabled" \{.*?\n\s*default\s*=\s*)\w+', r"\1true /* kept */ ? false : true // c", text, count=1, flags=re.DOTALL
            )
            for name, text in sources.texts.items()
        }
    elif change == "a gate that names no variable":
        sources.gates["monitoring"] = "monitoring_wrong"
    elif change == "an optional service without a gate":
        del sources.gates["mlflow"]
    elif change == "an older document with another port":
        sources.older["catalog"] = 9999
    elif change == "a document the policy lacks":
        sources.allowed.discard("grafana")
    elif change == "the generic document in the policy":
        sources.allowed.add(GENERIC_DOCUMENT)
    elif change == "the catalog document missing from the policy":
        sources.allowed -= set(sources.older)
    else:
        raise AssertionError(f"unknown planted defect {change!r}")
    return sources


def test_a_source_defect_is_caught() -> None:
    cases = {
        "a wrong port": "declares no such port",
        "a wrong container": "declares no such port",
        "a missing document": "differ from the reviewed web interfaces",
        "a document for an internal port": "service port without a web page",
        "a wrong health path": "health path",
        "a switch without a default": "literal true or false default",
        "a conditional default": "literal true or false default",
        "a commented conditional default": "literal true or false default",
        "a gate that names no variable": "literal true or false default",
        "an optional service without a gate": "has no gate",
        "an older document with another port": "port of no web interface document",
        "a document the policy lacks": "project policy allows",
        "the generic document in the policy": "project policy allows",
        "the catalog document missing from the policy": "project policy allows",
    }
    for change, expected in cases.items():
        found = source_problems(planted(Sources(), change))
        check(any(expected in message for message in found), f"{change} was not reported as {expected!r}: {found}")


def test_a_commented_literal_default_is_a_literal() -> None:
    for comment in ("# selected default", "// selected default", "/* selected default */", "/* selected\n     default */"):
        for value in ("true", "false"):
            sources = Sources()
            sources.texts = {
                name: re.sub(r'(variable "monitoring_enabled" \{.*?\n\s*default\s*=\s*)\w+', rf"\g<1>{value} {comment}", text, count=1, flags=re.DOTALL)
                for name, text in sources.texts.items()
            }
            check(variable_default("monitoring_enabled", sources.texts) == value, f"{value} {comment!r} is not read as {value}")
            found = [message for message in source_problems(sources) if "literal true or false default" in message]
            check(not found, f"{value} {comment!r} was reported: {found}")


def replaced(readme: str, old: str, new: str) -> str:
    check(old in readme, f"the planted defect needs {old!r} in the README")
    return readme.replace(old, new, 1)


def replace_heading(readme: str, change: Callable[[str], str]) -> str:
    """Return the README with the source line of its Web interfaces heading changed by ``change``.

    The parser's token map finds that line, so a heading with markup such as ``### *Web interfaces*`` is found too.
    """
    span = section_span(readme)
    if span is None:
        raise AssertionError("the planted defect needs a 'Web interfaces' subsection in Usage")
    lines = readme.splitlines(keepends=True)
    lines[span[0]] = change(lines[span[0]])
    return "".join(lines)


def usage_lines(readme: str) -> tuple[int, int]:
    """Return the source lines of the level 2 heading whose visible text is "Usage", from the parser's token map: (first line, line after it).

    A setext heading spans two lines. Markup in the heading does not count.
    """
    tokens = PARSER.parse(readme)
    for index, token in enumerate(tokens):
        if token.type == "heading_open" and token.tag == "h2" and token.map is not None and visible_text(tokens[index + 1]) == USAGE_TITLE:
            return token.map[0], token.map[1]
    raise AssertionError("the planted defect needs a level 2 'Usage' heading")


def before_usage(readme: str, text: str) -> str:
    """Return the README with ``text`` inserted before the first source line of its Usage heading."""
    first, _ = usage_lines(readme)
    lines = readme.splitlines(keepends=True)
    return "".join(lines[:first]) + text + "".join(lines[first:])


def replace_usage_heading(readme: str, heading: str) -> str:
    """Return the README with the source lines of its Usage heading replaced by ``heading``."""
    first, after = usage_lines(readme)
    lines = readme.splitlines(keepends=True)
    return "".join(lines[:first]) + heading + "".join(lines[after:])


def cell_table(cell: str, header: str = "Details") -> str:
    """Return a Markdown table with ``cell`` in its one body row, under the column ``header``."""
    return f"Service | {header}\n--- | ---\nAirflow | {cell}\n\n"


def readme_defect_cases(readme: str, defaults: dict[str, str | None]) -> dict[str, tuple[str, str]]:
    """Each planted README defect: the README with the defect and the message part the check must report."""
    wrong = "false" if defaults["monitoring_enabled"] == "true" else "true"
    airflow = "bash scripts/open_ui.sh airflow"
    table = "\n| Service | Port | Health path |\n| --- | --- | --- |\n| Airflow | 8080 | `/api/v2/version` |\n"
    return {
        "a missing host start": (replaced(readme, HOST_COMMAND, "bash scripts/host.sh status"), "must show"),
        "a missing list command": (replaced(readme, LIST_COMMAND, airflow), "must show"),
        "a command for a name that is not a web interface": (replaced(readme, airflow, "bash scripts/open_ui.sh postgres"), "not a web interface"),
        "a command for the generic document": (replaced(readme, airflow, f"bash scripts/open_ui.sh {GENERIC_DOCUMENT}"), "not a web interface"),
        "no open command": (replaced(readme, airflow, ""), "one 'bash scripts/open_ui.sh <name>' command"),
        "a port table": (replace_heading(readme, lambda line: line + table), "holds a table"),
        "a port number in the text": (replaced(readme, "Every other port of the host is internal.", "Airflow uses port 8080."), "names the port 8080"),
        "an aws command": (replaced(readme, airflow, "aws ssm start-session --target i-0123"), "must be a script command"),
        "a placeholder": (replaced(readme, airflow, "bash scripts/open_ui.sh <UI>"), "placeholder"),
        "the generic document in the text": (
            replaced(readme, "Every other port of the host is internal.", f"Every other port of the host is internal. {GENERIC_DOCUMENT}"),
            "generic document",
        ),
        "a wrong switch default": (readme + f"\nThe switch `monitoring_enabled` defaults to {wrong}.\n", "the Terraform default is"),
        "a wrong formatted switch default": (readme + f"\nThe switch `monitoring_enabled` defaults to `{wrong}`.\n", "the Terraform default is"),
        "a wrong default in by-default wording": (readme + f"\n`monitoring_enabled` is `{wrong}` by default.\n", "the Terraform default is"),
    }


def misplaced_section_cases(readme: str) -> dict[str, tuple[str, str]]:
    """Each misplaced or disguised section and port table: the README with the defect and the message part the check must report."""
    span = section_span(readme)
    if span is None:
        raise AssertionError("the planted defect needs a 'Web interfaces' subsection in Usage")
    lines = readme.splitlines(keepends=True)
    section, before = "".join(lines[span[0] :]).rstrip() + "\n", "".join(lines[: span[0]]).rstrip() + "\n"
    port_table = "| Service | Port | Health path |\n| --- | --- | --- |\n| Airflow | 8080 | `/api/v2/version` |\n\n"
    missing = f"README.md has no {SECTION!r} subsection in its Usage section"
    port_found = "the README holds a port table"
    cases = {
        "a missing section": (before, missing),
        "a section under Install": (before_usage(before, section + "\n"), missing),
        "a level 4 heading": (replace_heading(readme, lambda line: "#" + line), missing),
        "a subsection after it in Usage": (readme.rstrip() + "\n\n### Other usage\n\nRun the checks again.\n", "must be the last subsection of Usage"),
        "a port table elsewhere in the README": (before_usage(readme, port_table), port_found),
        "an indented subsection after it": (readme.rstrip() + "\n\n  ### More\n\nRun the checks again.\n", "must be the last subsection of Usage"),
        "the heading only inside a code fence": (replace_heading(readme, lambda line: "```text\n" + line + "```\n"), missing),
        "a table without leading pipes before Usage": (before_usage(readme, "Service | Port\n--- | ---\nAirflow | 8080\n\n"), port_found),
    }
    for markup in ("**Port**", "*Port*", "[Port](https://example.invalid)", "`Port`", "<span>Port</span>", "&#80;ort"):
        table = f"| Service | {markup} |\n| --- | --- |\n| Airflow | open it from the list |\n\n"
        cases[f"a table whose header cell is {markup}"] = (before_usage(readme, table), port_found)
    for line_break in ("<br>", "<br/>", "<br />"):
        table = f"Service | Details\n--- | ---\nAirflow | Airflow{line_break}8080\n\n"
        cases[f"a cell that joins a name and a port with {line_break}"] = (before_usage(readme, table), port_found)
    for element in ("![status](status.svg)", '<img src="status.svg" alt="">', "<svg></svg>", "<x-badge></x-badge>"):
        table = f"Service | Details\n--- | ---\nAirflow | Airflow{element}8080\n\n"
        cases[f"a cell that puts {element} between a name and a port"] = (before_usage(readme, table), port_found)
    for split in (
        "80<ruby>80</ruby>",
        "80<tt>80</tt>",
        "80<nobr>80</nobr>",
        "8<b>0</b>80",
        "80<blink>80</blink>",
        "80<!-- note -->80",
        "Airflow<br>80**80**",
        "Airflow<br>8<b>0</b>80",
        "Airflow<br>80<wbr>80",
        "Airflow<br>80<ruby>80</ruby>",
        "80&ZeroWidthSpace;80",
        "80&#8203;80",
        "Airflow<br>80&#x2060;80",
        "Airflow<br>80&#xfe0f;80",
        "Airflow<br>8080<br>HTTP",
        "8080<br>Airflow",
        "8080<br>8585",
        "Airflow 3<br>8080",
        "3<br>80<b>80</b>",
        "Airflow<br>8080\u24f5",
        "Airflow<br>8080\u00b9",
        "80&#x20e3;80",
        "8\ufe0f\u20e30\ufe0f\u20e38\ufe0f\u20e30\ufe0f\u20e3",
        "80\u0903\u094380",
        "\uff18\uff10\uff18\uff10",
        "Airflow<br>\u2078\u2070\u2078\u2070",
        "\u2467\u24ea\u2467\u24ea\u00b9",
        "\u2078\u2070\u2078\u2070\u24f5",
        "Airflow<br>8080\u00bd",
        "Airflow<br>8080\u24d0",
        "Airflow<br>8080\u2122",
        "Airflow<br>8080\u2139\ufe0f",
        "Airflow<br>8080\u33c7",
        "Airflow<br>8080\u33cd",
        "Airflow<br>8080\u01c3",
        "Airflow<br>8080\u02d0",
        "Airflow<br>8080\u02bc",
        "Airflow<br>8080\ua4f8",
        "80&#x200a;80",
        "80&thinsp;80",
        "80&nbsp;80",
        "80\t80",
        "80\x1f80",
        "80\x8580",
        "80\u300080",
    ):
        cases[f"a cell that splits a port with {split!r}"] = (before_usage(readme, cell_table(split)), port_found)
    return cases


def check_caught(cases: dict[str, tuple[str, str]], documents: dict[str, int], defaults: dict[str, str | None]) -> None:
    for name, (text, expected) in cases.items():
        found = readme_problems(text, documents, defaults)
        check(any(expected in message for message in found), f"{name} was not reported as {expected!r}: {found}")


def test_a_readme_defect_is_caught() -> None:
    readme = (ROOT / "README.md").read_text()
    documents = forward_documents()
    defaults = Sources().defaults
    check_caught(readme_defect_cases(readme, defaults), documents, defaults)
    wrong = "false" if defaults["monitoring_enabled"] == "true" else "true"
    right = defaults["monitoring_enabled"]
    allowed = {
        "a matching formatted default": readme + f"\nThe switch `monitoring_enabled` defaults to `{right}`.\n",
        "a configured override, not a default": readme + f"\nFor this run, `monitoring_enabled` is {wrong}.\n",
    }
    for cell in ("0.286 (0.001, 532)", "80 80", "8,080 rows", "5,100", "85.85", "80-80"):
        allowed[f"a cell that reads {cell}"] = before_usage(readme, cell_table(cell))
    for name, text in allowed.items():
        found = readme_problems(text, documents, defaults)
        check(not found, f"{name} was reported: {found}")


def test_a_table_cell_that_shows_a_port_is_caught() -> None:
    readme = (ROOT / "README.md").read_text()
    documents = forward_documents()
    defaults = Sources().defaults
    cells = {f"the bare port of {name}": before_usage(readme, cell_table(str(port))) for name, port in documents.items()}
    cells["a port in a header cell"] = before_usage(readme, cell_table("open it from the list", header="8080"))
    check_caught({name: (text, "the README holds a port table") for name, text in cells.items()}, documents, defaults)


def test_a_number_that_only_holds_the_digits_of_a_port_is_reported() -> None:
    """The accepted limits: the check reports these cells, and an author writes a real count with a thousands separator."""
    readme = (ROOT / "README.md").read_text()
    documents = forward_documents()
    limits = {
        "a timing with a unit after the digits": before_usage(readme, "Step | Time\n--- | ---\nLoad | 8080ms\n\n"),
        "a timing with a micro unit": before_usage(readme, "Step | Time\n--- | ---\nLoad | 8080µs\n\n"),
        "a timing with a decimal fraction": before_usage(readme, "Step | Time\n--- | ---\nLoad | 8080.5 ms\n\n"),
        "a version": before_usage(readme, "Tool | Version\n--- | ---\nAgent | v8080\n\n"),
        "a longer number": before_usage(readme, "Step | Rows\n--- | ---\nLoad | 18080\n\n"),
        "a full-width decimal fraction": before_usage(readme, "Step | Time\n--- | ---\nLoad | \uff18\uff10\uff18\uff10\uff0e\uff15 ms\n\n"),
        "a full-width version": before_usage(readme, "Tool | Version\n--- | ---\nAgent | \uff56\uff18\uff10\uff18\uff10\n\n"),
        "a unit symbol": before_usage(readme, "Step | Time\n--- | ---\nLoad | 8080\u33b3\n\n"),
        "a full-width unit": before_usage(readme, "Step | Size\n--- | ---\nLoad | 8080\uff2d\uff22\n\n"),
    }
    check_caught({name: (text, "the README holds a port table") for name, text in limits.items()}, documents, Sources().defaults)


def test_the_port_message_names_the_line_the_cell_the_port_and_the_fix() -> None:
    readme = (ROOT / "README.md").read_text()
    documents = forward_documents()
    defaults = Sources().defaults
    first_line = usage_lines(readme)[0] + 1
    source = "The ports and health paths come from 'bash scripts/open_ui.sh --list'"
    cases = {
        cell_table("8585<br>8080"): [
            f"the README holds a port table: line {first_line + 2}: the cell '8585<br>8080' shows the port {port}. {source}. "
            f"Write a real count with a thousands separator, such as {count}"
            for port, count in ((8080, "8,080"), (8585, "8,585"))
        ],
        cell_table("open it from the list", header="**Port**"): [
            f"the README holds a port table: line {first_line}: the cell '**Port**' is a Port cell. {source}"
        ],
    }
    for table, expected in cases.items():
        found = readme_problems(before_usage(readme, table), documents, defaults)
        check(found == expected, f"the messages must be {expected}: {found}")


def test_only_printable_ascii_or_a_digit_separates_the_digits_of_a_port() -> None:
    """Every assigned character between the two halves of 8080, in one table read through Markdown. A line end cannot stand inside a cell."""
    characters = [chr(code) for code in range(sys.maxunicode + 1) if unicodedata.category(chr(code)) not in ("Cn", "Co", "Cs") and chr(code) not in "\n\r"]
    rows = [f"| 80{'\\' if character in '|\\' else ''}{character}80 |\n" for character in characters]
    tokens = PARSER.parse("| Details |\n| --- |\n" + "".join(rows))
    cells = [tokens[index + 1] for index, token in enumerate(tokens) if token.type == "td_open"]
    check(len(cells) == len(characters), f"the table has {len(cells)} cells for {len(characters)} characters")
    separators = {character for character in characters if " " <= character <= "~" or unicodedata.digit(character, None) is not None}
    wrong = [
        f"U+{ord(character):04X}"
        for character, cell in zip(characters, cells, strict=True)
        if bool(shown_ports(cell, {"airflow": 8080})) == (character in separators)
    ]
    check(not wrong, f"{len(wrong)} of {len(characters)} characters break the rule, first {wrong[:10]}")


def test_a_misplaced_section_is_caught() -> None:
    readme = (ROOT / "README.md").read_text()
    documents = forward_documents()
    defaults = Sources().defaults
    check_caught(misplaced_section_cases(readme), documents, defaults)
    marked = replace_heading(readme, lambda _: "### *Web interfaces*\n")
    found = readme_problems(marked, documents, defaults)
    check(not found, f"a heading that renders as 'Web interfaces' was reported: {found}")
    for hard_break in ("  \n", "\\\n"):
        found_headings = headings(PARSER.parse(f"Web{hard_break}interfaces\n---\n"))
        check(found_headings == [(2, SECTION_TITLE, 0)], f"a heading with the hard break {hard_break!r} reads {found_headings}")


def test_the_plants_are_caught_under_a_marked_up_heading() -> None:
    readme = (ROOT / "README.md").read_text()
    documents = forward_documents()
    defaults = Sources().defaults
    marked = replace_heading(readme, lambda _: "### *Web interfaces*\n")
    check(not readme_problems(marked, documents, defaults), "the README with the heading '### *Web interfaces*' must pass the check")
    check_caught(readme_defect_cases(marked, defaults), documents, defaults)
    check_caught(misplaced_section_cases(marked), documents, defaults)


def test_the_plants_are_caught_under_a_formatted_usage_heading() -> None:
    readme = (ROOT / "README.md").read_text()
    documents = forward_documents()
    defaults = Sources().defaults
    for heading in ("## *Usage*\n", "## Usage ##\n", "Usage\n-----\n"):
        formatted = replace_usage_heading(readme, heading)
        check(not readme_problems(formatted, documents, defaults), f"the README with the Usage heading {heading!r} must pass the check")
        check_caught(readme_defect_cases(formatted, defaults), documents, defaults)
        check_caught(misplaced_section_cases(formatted), documents, defaults)
