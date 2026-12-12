Implementation contract for the experiment

Rust waypost::Node is Clone + Send + Sync. Node::open(dir: &Path) -> async anyhow::Result<Node> reads dir/network.json and dir/key. node.name() -> &str. All functions below return anyhow::Result. Change is serde JSON lower case fields {owner:String, name:String, version:u64, value:String, required:Vec<String>}, Clone + Debug. 
publish(&self,name:&str,value:&str) -> Change
snapshot(&self,owner:&str,name:&str) -> Option<Change>
async next(&self,owner:&str,name:&str,after:u64) -> Change
begin(&self,name:&str,previous:u64,value:&str,required:&[&str]) -> Change
applied(&self,change:&Change) -> ()
async wait(&self,change:&Change) -> ()
One pinned writer per coordinated topic. Uniquely named immutable backend IDs and serialized installation mandatory.

Go module waypost.local/sdk in go/. node := waypost.Open(socket string) *Node. Methods match Rust with ctx context.Context first, uint64 versions, []string required, Change by value (Snapshot returns *Change or nil, error). Local Unix socket one JSON line per connection, response {"result":...} or {"error":"..."}. Request {"op":"begin","name":"web","previous":0,"value":"green","required":["east"]}, others lowercase op and argument names above. 
Binary waypost init DIR prints public key, waypost serve DIR listens DIR/node.sock. network.json {"name":"east","members":{"east":{"key":"...","addr":"127.0.0.1:12345","topics":["web"]}},"dial":["west"],"writers":{"web":"owner"}}. topics authorize reading and publishing, only pinned writer can begin. Each peer pair needs one dial direction.
Key file is raw 32 bytes. One operator issues changes sequentially. Interrupted attempts resume using snapshot.
