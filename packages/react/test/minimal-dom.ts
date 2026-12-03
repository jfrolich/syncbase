/**
 * A minimal DOM for react-dom in Bun tests (no jsdom): enough for `createRoot`, text and
 * attributes, and `textContent` reads.
 */
// biome-ignore lint: the mock DOM element is used through react-dom only
export function installMinimalDom(): { document: { createElement(tag: string): any }; cleanup(): void } {
  class NodeMock {
    nodeType: number;
    nodeName: string;
    childNodes: NodeMock[] = [];
    parentNode: NodeMock | null = null;
    ownerDocument: DocMock;
    constructor(type: number, name: string, doc: DocMock) {
      this.nodeType = type;
      this.nodeName = name;
      this.ownerDocument = doc;
    }
    get firstChild(): NodeMock | null {
      return this.childNodes[0] ?? null;
    }
    get nextSibling(): NodeMock | null {
      if (!this.parentNode) return null;
      const i = this.parentNode.childNodes.indexOf(this);
      return this.parentNode.childNodes[i + 1] ?? null;
    }
    appendChild(c: NodeMock) {
      if (c.parentNode) c.parentNode.removeChild(c);
      c.parentNode = this;
      this.childNodes.push(c);
      return c;
    }
    insertBefore(c: NodeMock, ref: NodeMock | null) {
      if (!ref) return this.appendChild(c);
      if (c.parentNode) c.parentNode.removeChild(c);
      c.parentNode = this;
      const i = this.childNodes.indexOf(ref);
      this.childNodes.splice(i, 0, c);
      return c;
    }
    removeChild(c: NodeMock) {
      const i = this.childNodes.indexOf(c);
      if (i >= 0) this.childNodes.splice(i, 1);
      c.parentNode = null;
      return c;
    }
    get textContent(): string {
      return this.childNodes.map((c) => c.textContent).join("");
    }
    set textContent(v: string) {
      this.childNodes = [];
      if (v) this.appendChild(this.ownerDocument.createTextNode(String(v)));
    }
  }
  class TextMock extends NodeMock {
    nodeValue: string;
    constructor(text: string, doc: DocMock) {
      super(3, "#text", doc);
      this.nodeValue = String(text);
    }
    override get textContent() {
      return this.nodeValue;
    }
    override set textContent(v: string) {
      this.nodeValue = String(v);
    }
  }
  class ElemMock extends NodeMock {
    tagName: string;
    style: Record<string, string> = {};
    attributes = new Map<string, string>();
    constructor(tag: string, doc: DocMock) {
      super(1, tag.toUpperCase(), doc);
      this.tagName = tag.toUpperCase();
    }
    setAttribute(k: string, v: string) {
      this.attributes.set(k, String(v));
    }
    removeAttribute(k: string) {
      this.attributes.delete(k);
    }
    addEventListener() {}
    removeEventListener() {}
    get namespaceURI() {
      return "http://www.w3.org/1999/xhtml";
    }
  }
  interface DocMock {
    nodeType: number;
    documentElement: ElemMock;
    body: ElemMock;
    activeElement: null;
    defaultView: typeof globalThis;
    createElement(tag: string): ElemMock;
    createTextNode(t: string): TextMock;
    createComment(t: string): NodeMock;
    addEventListener(): void;
    removeEventListener(): void;
  }

  const doc: DocMock = {
    nodeType: 9,
    documentElement: null as unknown as ElemMock,
    body: null as unknown as ElemMock,
    activeElement: null,
    defaultView: globalThis,
    createElement(tag: string) {
      return new ElemMock(tag, doc);
    },
    createTextNode(t: string) {
      return new TextMock(t, doc);
    },
    createComment() {
      return new NodeMock(8, "#comment", doc);
    },
    addEventListener() {},
    removeEventListener() {},
  };
  doc.documentElement = new ElemMock("html", doc);
  doc.body = new ElemMock("body", doc);

  const g = globalThis as Record<string, unknown>;
  const prev = {
    window: g.window,
    document: g.document,
    HTMLIFrameElement: g.HTMLIFrameElement,
    IS_REACT_ACT_ENVIRONMENT: g.IS_REACT_ACT_ENVIRONMENT,
  };
  g.window = globalThis;
  g.document = doc;
  g.HTMLIFrameElement = class {};
  g.IS_REACT_ACT_ENVIRONMENT = true;

  return {
    document: doc,
    cleanup() {
      for (const [k, v] of Object.entries(prev)) {
        if (v === undefined) delete g[k];
        else g[k] = v;
      }
    },
  };
}
