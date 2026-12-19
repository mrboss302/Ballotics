package org.ballotics.lab01b;
import android.app.Activity;
import android.os.*;
import android.util.*;
import java.io.*;
import java.util.*;
import java.util.concurrent.CountDownLatch;
public class Bench extends Activity {
 static class Vote {String id,question,chamber,date,result;int session;HashMap<String,String> votes=new HashMap<>();}
 long last; volatile long gap;
 volatile boolean done;
 Handler ui=new Handler(Looper.getMainLooper());
 public void onCreate(Bundle b){
  super.onCreate(b);
  last=SystemClock.uptimeMillis();
  ui.post(new Runnable(){public void run(){long t=SystemClock.uptimeMillis();gap=Math.max(gap,t-last);last=t;if(!done)ui.postDelayed(this,10);}});
  new Thread(()->{try{runBench();}catch(Throwable e){Log.e("CD01B","failure",e);}finally{done=true;}}).start();
 }
 public void onStop(){super.onStop();Log.i("CD01B","stopped");}
 public void onRestart(){super.onRestart();Log.i("CD01B","restored");}
 static int mem(String key)throws Exception{
  try(BufferedReader r=new BufferedReader(new FileReader("/proc/self/status"))){
   String s;while((s=r.readLine())!=null)if(s.startsWith(key+":"))return Integer.parseInt(s.split("\\s+")[1]);
  }return -1;
 }
 static ArrayList<Vote> parse(byte[] bytes)throws Exception{
  ArrayList<Vote> rows=new ArrayList<>();
  try(JsonReader r=new JsonReader(new InputStreamReader(new ByteArrayInputStream(bytes),"UTF-8"))){
   r.beginObject();while(r.hasNext()){
    if(!r.nextName().equals("votes")){r.skipValue();continue;}
    r.beginArray();while(r.hasNext()){
     Vote v=new Vote();r.beginObject();while(r.hasNext()){
      switch(r.nextName()){
       case "id":v.id=r.nextString();break;
       case "date":v.date=r.nextString();break;
       case "question":v.question=r.nextString();break;
       case "result":v.result=r.nextString();break;
       case "session":v.session=r.nextInt();break;
       case "chamber":v.chamber=r.nextString();break;
       case "member_votes":r.beginObject();while(r.hasNext())v.votes.put(r.nextName(),r.nextString());r.endObject();break;
       default:r.skipValue();
      }
     }r.endObject();rows.add(v);
    }r.endArray();
   }r.endObject();
  }return rows;
 }
 static long now(){return System.nanoTime();}
 ArrayList<Vote> feed(String name)throws Exception{
  return parse(java.nio.file.Files.readAllBytes(new File(getFilesDir(),name+".json").toPath()));
 }
 int history(String name)throws Exception{
  try(JsonReader r=new JsonReader(new FileReader(new File(getFilesDir(),"C/history/K000401/"+name+".json")))){
   int n=0;r.beginArray();while(r.hasNext()){r.beginArray();while(r.hasNext())r.nextString();r.endArray();n++;}r.endArray();return n;
  }
 }
 ArrayList<String> query(android.database.sqlite.SQLiteDatabase db,String sql){
  ArrayList<String> out=new ArrayList<>();
  try(android.database.Cursor c=db.rawQuery(sql,null)){while(c.moveToNext())out.add(c.getString(0));}return out;
 }
 String pass(String mode)throws Exception{
  long a=now();android.database.sqlite.SQLiteDatabase db=null;
  ArrayList<Vote> rows=new ArrayList<>();ArrayList<String> ids=new ArrayList<>();
  if(mode.equals("D")){
   db=android.database.sqlite.SQLiteDatabase.openDatabase(new File(getFilesDir(),"D.sqlite").getPath(),null,android.database.sqlite.SQLiteDatabase.OPEN_READONLY);
   ids=query(db,"select id from votes order by date desc,id desc limit 20");
  }else{
   if(mode.equals("A"))rows=feed("A");
   else if(mode.equals("B")){
    rows=feed("B/119-2-H");rows.addAll(feed("B/119-2-S"));
    rows.sort((x,y)->x.date.equals(y.date)?y.id.compareTo(x.id):y.date.compareTo(x.date));
   }else rows=feed("C/recent");
   for(int i=0;i<20;i++)ids.add(rows.get(i).id);
  }
  long b=now();int detail=0,history=0;
  if(db!=null)detail=query(db,"select category_id from ballots where vote_id=(select row_id from votes where id='119-2-S-329')").size();
  else if(mode.equals("C"))detail=feed("C/detail/119-2-S-329").get(0).votes.size();
  else for(Vote v:rows)if(v.id.equals("119-2-S-329")){detail=v.votes.size();break;}
  long c=now();
  if(db!=null)history=query(db,"select vote_id from ballots b join identities i on b.identity_id=i.row_id where member_id='K000401'").size();
  else if(mode.equals("C"))history=history("119-1-H")+history("119-2-H");
  else{
   if(mode.equals("B"))rows.addAll(feed("B/119-1-H"));
   for(Vote v:rows)if(v.votes.containsKey("K000401"))history++;
  }
  long d=now();int held=mem("VmRSS");if(db!=null)db.close();
  return (b-a)/1e6+","+(c-b)/1e6+","+(d-c)/1e6+","+String.join("|",ids)+","+detail+","+history+","+held;
 }
 void runBench()throws Exception{
  String mode=getIntent().getStringExtra("version");
  try(PrintWriter w=new PrintWriter(new File(getFilesDir(),mode+".csv"))){
   w.println("pass,feedMs,detailMs,historyMs,ids,detail,history,heldKiB,releasedKiB,peakKiB,gapMs");
   for(int i=0;i<6;i++){gap=0;String row=pass(mode);System.gc();Thread.sleep(150);w.println(i+","+row+","+mem("VmRSS")+","+mem("VmHWM")+","+gap);w.flush();}
  }
 }
}
