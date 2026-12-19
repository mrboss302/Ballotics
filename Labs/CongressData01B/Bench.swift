import Foundation
import Darwin
import SQLite3
struct Vote: Decodable {
    let id, question, date: String
    let member_votes: [String:String]?
}
struct Feed: Decodable {let votes:[Vote]}
func now()->Double {ProcessInfo.processInfo.systemUptime*1000}
func rss()->Int {
    var info=mach_task_basic_info()
    var count=mach_msg_type_number_t(MemoryLayout.size(ofValue:info)/4)
    let code=withUnsafeMutablePointer(to:&info) { p in p.withMemoryRebound(to:integer_t.self,capacity:Int(count)){task_info(mach_task_self_,task_flavor_t(MACH_TASK_BASIC_INFO),$0,&count)} }
    return code==KERN_SUCCESS ? Int(info.resident_size)/1024 : -1
}
let root=URL(fileURLWithPath:CommandLine.arguments[1]), mode=CommandLine.arguments[2]
let decoder=JSONDecoder()
func load(_ name:String)->Data {try! Data(contentsOf:root.appendingPathComponent(name+".json"))}
func feed(_ name:String)->[Vote]{try! decoder.decode(Feed.self,from:load(name)).votes}
func count(_ name:String)->Int {try! decoder.decode([[String?]].self,from:load("C/history/K000401/"+name)).count}
func query(_ db:OpaquePointer?,_ sql:String)->[String]{
 var stmt:OpaquePointer?
 precondition(sqlite3_prepare_v2(db,sql,-1,&stmt,nil)==SQLITE_OK)
 defer{sqlite3_finalize(stmt)}
 var rows=[String]()
 while sqlite3_step(stmt)==SQLITE_ROW{rows.append(String(cString:sqlite3_column_text(stmt,0)))}
 return rows
}
let timer=DispatchSource.makeTimerSource(queue:.main)
var last=now(),gap=0.0
timer.schedule(deadline:.now(),repeating:.milliseconds(10))
timer.setEventHandler {gap=max(gap,now()-last);last=now()}
timer.resume()
func run()->String {
 let start=now()
 var db:OpaquePointer?
 var rows=[Vote](), recent=[String]()
 defer{if db != nil {sqlite3_close(db)}}
 if mode=="D" {
  precondition(sqlite3_open_v2(root.appendingPathComponent("D.sqlite").path,&db,SQLITE_OPEN_READONLY,nil)==SQLITE_OK)
  recent=query(db,"select id from votes order by date desc,id desc limit 20")
 }else{
  if mode=="A"{rows=feed("A")}
  else if mode=="B"{rows=feed("B/119-2-H")+feed("B/119-2-S");rows.sort{($0.date,$0.id)>($1.date,$1.id)}}
  else {rows=feed("C/recent")}
  recent=rows.prefix(20).map{$0.id}
 }
 let first=now()
 let detail:Int
 if mode=="D" {detail=query(db,"select category_id from ballots where vote_id=(select row_id from votes where id='119-2-S-329')").count}
 else if mode=="C" {detail=feed("C/detail/119-2-S-329")[0].member_votes!.count}
 else {detail=rows.first{$0.id=="119-2-S-329"}!.member_votes!.count}
 let loaded=now()
 var history=0
 if mode=="D"{history=query(db,"select vote_id from ballots b join identities i on b.identity_id=i.row_id where member_id='K000401'").count}
 else if mode=="C"{history=count("119-1-H")+count("119-2-H")}
 else {
  if mode=="B"{rows+=feed("B/119-1-H")}
  history=rows.reduce(0){$0+($1.member_votes?["K000401"] == nil ? 0 : 1)}
 }
 let end=now()
 let held=withExtendedLifetime(rows){rss()}
 return "\(first-start),\(loaded-first),\(end-loaded),\(recent.joined(separator:"|")),\(detail),\(history),\(held)"
}
DispatchQueue.global(qos:.userInitiated).async{
 print("pass,feedMs,detailMs,historyMs,ids,detail,history,heldKiB,releasedKiB,peakKiB,gapMs")
 for i in 0..<6{
  DispatchQueue.main.sync{gap=0}
  let row=autoreleasepool{run()}
  Thread.sleep(forTimeInterval:0.15)
  var u=rusage();getrusage(RUSAGE_SELF,&u)
  let g=DispatchQueue.main.sync{gap}
  print("\(i),\(row),\(rss()),\(u.ru_maxrss/1024),\(g)")
 }
 exit(0)
}
dispatchMain()
