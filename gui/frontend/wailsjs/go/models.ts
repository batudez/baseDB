export namespace main {
	
	export class Line {
	    text: string;
	    kind: string;
	
	    static createFrom(source: any = {}) {
	        return new Line(source);
	    }
	
	    constructor(source: any = {}) {
	        if ('string' === typeof source) source = JSON.parse(source);
	        this.text = source["text"];
	        this.kind = source["kind"];
	    }
	}
	export class ConsoleResult {
	    lines: Line[];
	    inTx: boolean;
	    prompt: string;
	
	    static createFrom(source: any = {}) {
	        return new ConsoleResult(source);
	    }
	
	    constructor(source: any = {}) {
	        if ('string' === typeof source) source = JSON.parse(source);
	        this.lines = this.convertValues(source["lines"], Line);
	        this.inTx = source["inTx"];
	        this.prompt = source["prompt"];
	    }
	
		convertValues(a: any, classs: any, asMap: boolean = false): any {
		    if (!a) {
		        return a;
		    }
		    if (a.slice && a.map) {
		        return (a as any[]).map(elem => this.convertValues(elem, classs));
		    } else if ("object" === typeof a) {
		        if (asMap) {
		            for (const key of Object.keys(a)) {
		                a[key] = new classs(a[key]);
		            }
		            return a;
		        }
		        return new classs(a);
		    }
		    return a;
		}
	}
	export class Entry {
	    key: string;
	    keyB64: string;
	    value: string;
	    size: number;
	    keyBinary: boolean;
	    valueBinary: boolean;
	
	    static createFrom(source: any = {}) {
	        return new Entry(source);
	    }
	
	    constructor(source: any = {}) {
	        if ('string' === typeof source) source = JSON.parse(source);
	        this.key = source["key"];
	        this.keyB64 = source["keyB64"];
	        this.value = source["value"];
	        this.size = source["size"];
	        this.keyBinary = source["keyBinary"];
	        this.valueBinary = source["valueBinary"];
	    }
	}
	export class Info {
	    mode: string;
	    where: string;
	    nodes: string[];
	    pin: string;
	    demo: boolean;
	    cluster: boolean;
	
	    static createFrom(source: any = {}) {
	        return new Info(source);
	    }
	
	    constructor(source: any = {}) {
	        if ('string' === typeof source) source = JSON.parse(source);
	        this.mode = source["mode"];
	        this.where = source["where"];
	        this.nodes = source["nodes"];
	        this.pin = source["pin"];
	        this.demo = source["demo"];
	        this.cluster = source["cluster"];
	    }
	}
	
	export class LoadInfo {
	    running: boolean;
	    clients: number;
	    ops: number;
	    errors: number;
	    lastError: string;
	
	    static createFrom(source: any = {}) {
	        return new LoadInfo(source);
	    }
	
	    constructor(source: any = {}) {
	        if ('string' === typeof source) source = JSON.parse(source);
	        this.running = source["running"];
	        this.clients = source["clients"];
	        this.ops = source["ops"];
	        this.errors = source["errors"];
	        this.lastError = source["lastError"];
	    }
	}
	export class Node {
	    id: string;
	    addr: string;
	    up: boolean;
	    role: string;
	    leader: string;
	    term: number;
	    applied: number;
	    lag: number;
	    logFirst: number;
	    logLast: number;
	    snapshot: number;
	    contact: string;
	    members: string;
	    keys: number;
	    error: string;
	    clustered: boolean;
	
	    static createFrom(source: any = {}) {
	        return new Node(source);
	    }
	
	    constructor(source: any = {}) {
	        if ('string' === typeof source) source = JSON.parse(source);
	        this.id = source["id"];
	        this.addr = source["addr"];
	        this.up = source["up"];
	        this.role = source["role"];
	        this.leader = source["leader"];
	        this.term = source["term"];
	        this.applied = source["applied"];
	        this.lag = source["lag"];
	        this.logFirst = source["logFirst"];
	        this.logLast = source["logLast"];
	        this.snapshot = source["snapshot"];
	        this.contact = source["contact"];
	        this.members = source["members"];
	        this.keys = source["keys"];
	        this.error = source["error"];
	        this.clustered = source["clustered"];
	    }
	}
	export class Page {
	    entries: Entry[];
	    total: number;
	    more: boolean;
	    next: string;
	
	    static createFrom(source: any = {}) {
	        return new Page(source);
	    }
	
	    constructor(source: any = {}) {
	        if ('string' === typeof source) source = JSON.parse(source);
	        this.entries = this.convertValues(source["entries"], Entry);
	        this.total = source["total"];
	        this.more = source["more"];
	        this.next = source["next"];
	    }
	
		convertValues(a: any, classs: any, asMap: boolean = false): any {
		    if (!a) {
		        return a;
		    }
		    if (a.slice && a.map) {
		        return (a as any[]).map(elem => this.convertValues(elem, classs));
		    } else if ("object" === typeof a) {
		        if (asMap) {
		            for (const key of Object.keys(a)) {
		                a[key] = new classs(a[key]);
		            }
		            return a;
		        }
		        return new classs(a);
		    }
		    return a;
		}
	}
	export class Stats {
	    keys: number;
	    height: number;
	    leaves: number;
	    internals: number;
	    pagesAllocated: number;
	    pagesFree: number;
	    poolFrames: number;
	    poolHits: number;
	    poolMisses: number;
	    evictions: number;
	    pageWrites: number;
	    logBytes: number;
	    locksGranted: number;
	    locksWaited: number;
	    deadlocks: number;
	    locksHeld: number;
	    commits: number;
	    fsyncs: number;
	    rows: string[][];
	
	    static createFrom(source: any = {}) {
	        return new Stats(source);
	    }
	
	    constructor(source: any = {}) {
	        if ('string' === typeof source) source = JSON.parse(source);
	        this.keys = source["keys"];
	        this.height = source["height"];
	        this.leaves = source["leaves"];
	        this.internals = source["internals"];
	        this.pagesAllocated = source["pagesAllocated"];
	        this.pagesFree = source["pagesFree"];
	        this.poolFrames = source["poolFrames"];
	        this.poolHits = source["poolHits"];
	        this.poolMisses = source["poolMisses"];
	        this.evictions = source["evictions"];
	        this.pageWrites = source["pageWrites"];
	        this.logBytes = source["logBytes"];
	        this.locksGranted = source["locksGranted"];
	        this.locksWaited = source["locksWaited"];
	        this.deadlocks = source["deadlocks"];
	        this.locksHeld = source["locksHeld"];
	        this.commits = source["commits"];
	        this.fsyncs = source["fsyncs"];
	        this.rows = source["rows"];
	    }
	}

}

