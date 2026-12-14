#property copyright "ISCC"
#property version "1.21"
#property indicator_chart_window
#property indicator_plots 0
#include "ISCC Chart Recorder.mqh"

// Only owned chart objects and two local files are used. No trading functions.
const string PREFIX="ISCC_TV_";
const string INPUT_FILE="iscc-candle-levels.csv";

struct Marker {
   string id,revision,symbol,timeframe,tool,side;
   datetime time;
   double price;
   color lineColor;
};

color FromRgb(long rgb) {
   return (color)(((rgb & 255)<<16) | (rgb & 65280) | ((rgb>>16) & 255));
}

long ToRgb(color value) {
   long native=(long)value;
   return ((native & 255)<<16) | (native & 65280) | ((native>>16) & 255);
}

bool ReadLine(int handle,string &fields[]) {
   if(FileIsEnding(handle)) return false;
   string line=FileReadString(handle);
   StringReplace(line,"\r","");
   return StringSplit(line,'\t',fields)>0;
}

// Reuse decoded rows only on a timer turn that cannot publish an ACK. Every
// actual object audit still reads and validates the complete current file.
Marker inputMarkers[];
string cachedInputGeneration="";
int cachedInputProtocol=0;
bool cachedInputValid=false;

bool Load(string &generation,int &protocol,bool allowCache=false) {
   int handle=FileOpen(RECORDER_ROOT+INPUT_FILE,FILE_READ|FILE_TXT|FILE_ANSI|FILE_SHARE_READ|FILE_COMMON,0,CP_UTF8);
   if(handle==INVALID_HANDLE) {cachedInputValid=false;return false;}
   string parts[];
   bool valid=ReadLine(handle,parts) && ArraySize(parts)==4 && parts[0]=="ISCC_CANDLE_LEVELS" && (parts[1]=="1" || parts[1]=="2");
   protocol=valid ? (int)StringToInteger(parts[1]) : 0;
   int count=valid ? (int)StringToInteger(parts[3]) : -1;
   if(!valid || count<0 || count>2000) {cachedInputValid=false;FileClose(handle);return false;}
   generation=parts[2];
   if(StringLen(generation)!=64) {cachedInputValid=false;FileClose(handle);return false;}
   if(allowCache && cachedInputValid && generation==cachedInputGeneration
      && protocol==cachedInputProtocol && count==ArraySize(inputMarkers)) {
      FileClose(handle);
      return true;
   }
   ArrayResize(inputMarkers,count);
   for(int i=0;i<count;i++) {
      if(!ReadLine(handle,parts) || ArraySize(parts)!=(protocol==2 ? 9 : 8)) {valid=false;break;}
      inputMarkers[i].id=parts[0];inputMarkers[i].revision=parts[1];inputMarkers[i].symbol=parts[2];
      inputMarkers[i].timeframe=parts[3];inputMarkers[i].time=(datetime)StringToInteger(parts[4]);
      inputMarkers[i].price=StringToDouble(parts[5]);inputMarkers[i].tool=parts[6];inputMarkers[i].side=parts[7];
      long rgb=protocol==2 ? StringToInteger(parts[8]) : (inputMarkers[i].side=="high" ? 16737095 : 49151);
      if(rgb<0 || rgb>16777215) {valid=false;break;}
      inputMarkers[i].lineColor=FromRgb(rgb);
      if(StringLen(inputMarkers[i].id)!=24 || inputMarkers[i].price<=0 || !MathIsValidNumber(inputMarkers[i].price)
         || inputMarkers[i].time<=0 || (inputMarkers[i].tool!="line" && inputMarkers[i].tool!="ray")
         || (inputMarkers[i].side!="high" && inputMarkers[i].side!="low" && inputMarkers[i].side!="price")) {valid=false;break;}
   }
   if(valid) valid=ReadLine(handle,parts) && ArraySize(parts)==3 && parts[0]=="END" && parts[1]==generation && (int)StringToInteger(parts[2])==count;
   FileClose(handle);
   cachedInputValid=valid;
   if(valid) {
      cachedInputGeneration=generation;cachedInputProtocol=protocol;
   }
   return valid;
}

// ACK files expire after five seconds in the receiver. Refresh them only after
// a completed verification, every two seconds for unchanged charts. Never keep
// an old ready result alive by rewriting it on a skipped timer turn.
const ulong VERIFY_INTERVAL_MS=2000;
const ulong CLEANUP_INTERVAL_MS=30000;
const ulong BACKGROUND_CLEANUP_BUDGET_MS=150;
const int BACKGROUND_CLEANUP_OBJECTS=8;
string verifiedGeneration="",verifiedTopology="";
int verifiedProtocol=0;
bool verified=false,cleanupVerified=false;
string previousIds[],previousSymbols[],previousRevisions[];
ulong lastVerifiedAt=0,lastCleanupAt=0;
ulong lastTimerAt=0,lastFailureLogAt=0;
ulong lastRoleHeartbeat=0;
string recorderRevision="";
bool inactiveCleaned=false;
int sweepChart=0,sweepObject=-1;

bool Contains(Marker &markers[],string name,string symbol) {
   for(int i=0;i<ArraySize(markers);i++)
      if(PREFIX+markers[i].id==name && markers[i].symbol==symbol) return true;
   return false;
}

bool DeleteOwned(long chart,string name,bool &changed) {
   if(ObjectFind(chart,name)<0) return true;
   changed=true;
   return ObjectDelete(chart,name) && ObjectFind(chart,name)<0;
}

bool EnsureInteger(long chart,string name,ENUM_OBJECT_PROPERTY_INTEGER property,long expected,bool &changed) {
   long actual;
   if(!ObjectGetInteger(chart,name,property,0,actual)) return false;
   if(actual==expected) return true;
   if(!ObjectSetInteger(chart,name,property,expected)) return false;
   changed=true;
   return ObjectGetInteger(chart,name,property,0,actual) && actual==expected;
}

bool EnsurePrice(long chart,string name,double expected,bool &changed) {
   double actual;
   if(!ObjectGetDouble(chart,name,OBJPROP_PRICE,0,actual)) return false;
   if(MathAbs(actual-expected)<0.00000001) return true;
   if(!ObjectSetDouble(chart,name,OBJPROP_PRICE,0,expected)) return false;
   changed=true;
   return ObjectGetDouble(chart,name,OBJPROP_PRICE,0,actual) && MathAbs(actual-expected)<0.00000001;
}

bool EnsureTooltip(long chart,string name,string expected,bool &changed) {
   string actual;
   if(!ObjectGetString(chart,name,OBJPROP_TOOLTIP,0,actual)) return false;
   if(actual==expected) return true;
   if(!ObjectSetString(chart,name,OBJPROP_TOOLTIP,expected)) return false;
   changed=true;
   return ObjectGetString(chart,name,OBJPROP_TOOLTIP,0,actual) && actual==expected;
}

bool Draw(long chart,Marker &marker,bool &changed) {
   string name=PREFIX+marker.id;
   // The user chose native full horizontal levels in MT5 for both TV tools.
   // MT5 itself draws their prices on its standard right-hand price scale.
   // Source candle/timeframe/side and the exact confirmed price remain intact.
   int window=ObjectFind(chart,name);
   if(window>=0) {
      long type;
      if(!ObjectGetInteger(chart,name,OBJPROP_TYPE,0,type)) return false;
      if(window!=0 || type!=OBJ_HLINE) {
         if(!ObjectDelete(chart,name)) return false;
         changed=true;
         if(ObjectFind(chart,name)>=0) return false;
         window=-1;
      }
   }
   if(window<0) {
      if(!ObjectCreate(chart,name,OBJ_HLINE,0,0,marker.price)) return false;
      changed=true;
      // A queued ObjectCreate is not confirmation of an applied level.
      if(ObjectFind(chart,name)!=0) return false;
   }
   // Verify actual properties on each audit; write only changed values. This
   // repairs deleted/edited owned objects without repainting unchanged charts.
   return EnsurePrice(chart,name,marker.price,changed)
      && EnsureInteger(chart,name,OBJPROP_COLOR,marker.lineColor,changed)
      && EnsureInteger(chart,name,OBJPROP_WIDTH,1,changed)
      && EnsureInteger(chart,name,OBJPROP_STYLE,STYLE_SOLID,changed)
      && EnsureInteger(chart,name,OBJPROP_BACK,false,changed)
      && EnsureInteger(chart,name,OBJPROP_TIMEFRAMES,OBJ_ALL_PERIODS,changed)
      && EnsureInteger(chart,name,OBJPROP_SELECTABLE,false,changed)
      && EnsureInteger(chart,name,OBJPROP_SELECTED,false,changed)
      && EnsureInteger(chart,name,OBJPROP_HIDDEN,false,changed)
      && EnsureTooltip(chart,name,"TV → MT5 | "+marker.timeframe+" | "+marker.side+" | "+TimeToString(marker.time),changed);
}

void AuditMarkers(long &charts[],string &symbols[],bool &changed[],bool &priority[],bool first,
                  bool &found[],bool &ready[]) {
   for(int c=0;c<ArraySize(charts);c++) {
      for(int i=0;i<ArraySize(inputMarkers);i++) {
         if(priority[i]!=first || symbols[c]!=inputMarkers[i].symbol) continue;
         found[i]=true;
         bool objectChanged=false;
         if(!Draw(charts[c],inputMarkers[i],objectChanged)) ready[i]=false;
         if(objectChanged) changed[c]=true;
      }
      if(changed[c]) ChartRedraw(charts[c]);
      changed[c]=false;
   }
}

bool WriteAck(string ack,string generation,int protocol,bool &found[],bool &ready[]) {
   string temp=ack+".tmp";
   int output=FileOpen(temp,FILE_WRITE|FILE_TXT|FILE_ANSI|FILE_COMMON,0,CP_UTF8);
   if(output==INVALID_HANDLE) return false;
   string tail="\t"+generation+"\t"+IntegerToString(ArraySize(inputMarkers))+"\n";
   bool written=FileWriteString(output,"ISCC_CANDLE_LEVELS_ACK\t"+IntegerToString(protocol)+tail)>0;
   for(int i=0;i<ArraySize(inputMarkers) && written;i++) {
      int digits=(int)SymbolInfoInteger(inputMarkers[i].symbol,SYMBOL_DIGITS);
      string row=inputMarkers[i].id+"\t"+inputMarkers[i].revision+"\t"+inputMarkers[i].symbol+"\t"
         +(found[i] && ready[i] ? "ready" : "pending")+"\t"+DoubleToString(inputMarkers[i].price,digits);
      if(protocol==2) row+="\t"+IntegerToString(ToRgb(inputMarkers[i].lineColor));
      written=FileWriteString(output,row+"\n")>0;
   }
   if(written) written=FileWriteString(output,"END"+tail)>0;
   FileClose(output);
   return written && FileMove(temp,FILE_COMMON,ack,FILE_COMMON|FILE_REWRITE);
}

void LogRetry(string step,ulong timerGap,ulong startedAt) {
   ulong now=GetTickCount64();
   if(lastFailureLogAt!=0 && now-lastFailureLogAt<5000) return;
   lastFailureLogAt=now;
   PrintFormat("ISCC levels retry: step=%s, timerGap=%I64u ms, elapsed=%I64u ms",step,timerGap,now-startedAt);
}

void SweepOrphans(long &charts[],string &symbols[]) {
   ulong startedAt=GetTickCount64();
   if(startedAt-lastCleanupAt<CLEANUP_INTERVAL_MS || ArraySize(charts)==0) return;
   if(sweepChart>=ArraySize(charts)) {sweepChart=0;sweepObject=-1;}
   long chart=charts[sweepChart];
   if(sweepObject<0) sweepObject=ObjectsTotal(chart)-1;
   bool changed=false;
   for(int checked=0;checked<BACKGROUND_CLEANUP_OBJECTS && sweepObject>=0
       && GetTickCount64()-startedAt<BACKGROUND_CLEANUP_BUDGET_MS;checked++) {
      string name=ObjectName(chart,sweepObject);
      if(StringFind(name,PREFIX)==0 && !Contains(inputMarkers,name,symbols[sweepChart])) {
         if(!DeleteOwned(chart,name,changed)) break;
      }
      sweepObject--;
   }
   if(changed) ChartRedraw(chart);
   ulong finishedAt=GetTickCount64();
   if(finishedAt-startedAt>=1000)
      PrintFormat("ISCC levels background cleanup: chart=%s, elapsed=%I64u ms",symbols[sweepChart],finishedAt-startedAt);
   if(sweepObject<0 && ++sweepChart>=ArraySize(charts)) {sweepChart=0;lastCleanupAt=finishedAt;}
}

int OnInit() {
   verified=false;cleanupVerified=false;
   IndicatorSetString(INDICATOR_SHORTNAME,"ISCC Candle Levels Managed");
   cachedInputValid=false;ArrayResize(inputMarkers,0);ArrayResize(previousIds,0);ArrayResize(previousSymbols,0);
   ArrayResize(previousRevisions,0);lastTimerAt=0;lastFailureLogAt=0;
   sweepChart=0;sweepObject=-1;
   if(!EventSetTimer(1)) return INIT_FAILED;
   return INIT_SUCCEEDED;
}
void OnDeinit(const int reason) {EventKillTimer();}
int OnCalculate(const int rates_total,const int prev_calculated,const datetime &time[],
   const double &open[],const double &high[],const double &low[],const double &close[],
   const long &tick_volume[],const long &volume[],const int &spread[]) {return rates_total;}

void OnTimer() {
   ulong startedAt=GetTickCount64();
   ulong timerGap=lastTimerAt==0 ? 0 : startedAt-lastTimerAt;
   lastTimerAt=startedAt;
   string revision="",server=AccountInfoString(ACCOUNT_SERVER);
   long account=AccountInfoInteger(ACCOUNT_LOGIN);
   {
      bool selected=RecorderSelected(account,server,revision);
      bool roleChanged=revision!=recorderRevision;
      if(roleChanged) {verified=false;cleanupVerified=false;inactiveCleaned=false;recorderRevision=revision;}
      if(!selected && !inactiveCleaned) {
         inactiveCleaned=true;
         for(long chart=ChartFirst();chart>=0;chart=ChartNext(chart)) {
            if(ObjectsDeleteAll(chart,PREFIX)>0) ChartRedraw(chart);
            for(int i=ObjectsTotal(chart)-1;i>=0;i--)
               if(StringFind(ObjectName(chart,i),PREFIX)==0) inactiveCleaned=false;
         }
      }
      ulong stamp=GetTickCount64();
      if(roleChanged || stamp-lastRoleHeartbeat>=2000) {
         RecorderHeartbeat(account,server,"levels",revision,selected || !inactiveCleaned,
            TerminalInfoInteger(TERMINAL_CONNECTED) && (!selected || verified));
         lastRoleHeartbeat=stamp;
      }
      if(!selected) return;
      inactiveCleaned=false;
   }
   long charts[];string symbols[];bool changed[];
   string topology="";
   for(long chart=ChartFirst();chart>=0;chart=ChartNext(chart)) {
      int index=ArraySize(charts);
      ArrayResize(charts,index+1);ArrayResize(symbols,index+1);ArrayResize(changed,index+1);
      charts[index]=chart;symbols[index]=ChartSymbol(chart);changed[index]=false;
      topology+=IntegerToString(chart)+":"+IntegerToString(StringLen(symbols[index]))+":"
         +symbols[index]+":"+IntegerToString((long)ChartPeriod(chart))+";";
   }
   ulong now=GetTickCount64();
   string generation;int protocol;
   bool allowInputCache=verified && topology==verifiedTopology && now-lastVerifiedAt<VERIFY_INTERVAL_MS;
   if(!Load(generation,protocol,allowInputCache)) {verified=false;LogRetry("input",timerGap,startedAt);return;}
   bool stateChanged=generation!=verifiedGeneration || protocol!=verifiedProtocol || topology!=verifiedTopology;
   if(verified && !stateChanged && now-lastVerifiedAt<VERIFY_INTERVAL_MS) return;
   bool fullCleanup=topology!=verifiedTopology || !cleanupVerified || (stateChanged && !verified);
   bool prioritize=stateChanged && verified && !fullCleanup;
   verified=false;
   bool cleanupReady=true;
   // A verified, unchanged topology only needs removals from the previous
   // snapshot. Reserve the exhaustive sweep for startup and recovery.
   if(fullCleanup) {
      sweepChart=0;sweepObject=-1;
      for(int c=0;c<ArraySize(charts);c++) {
         long chart=charts[c];
         for(int j=ObjectsTotal(chart)-1;j>=0;j--) {
            string name=ObjectName(chart,j);
            if(StringFind(name,PREFIX)==0 && !Contains(inputMarkers,name,symbols[c])) {
               if(!ObjectDelete(chart,name) || ObjectFind(chart,name)>=0) cleanupReady=false;
               changed[c]=true;
            }
         }
      }
      cleanupVerified=cleanupReady;
      if(cleanupReady) lastCleanupAt=GetTickCount64();
   } else if(stateChanged) {
      for(int i=0;i<ArraySize(previousIds);i++) {
         string name=PREFIX+previousIds[i];
         string symbol=previousSymbols[i];
         if(Contains(inputMarkers,name,symbol)) continue;
         for(int c=0;c<ArraySize(charts);c++) {
            if(symbols[c]!=symbol) continue;
            bool objectChanged=false;
            if(!DeleteOwned(charts[c],name,objectChanged)) cleanupReady=false;
            if(objectChanged) changed[c]=true;
         }
      }
      cleanupVerified=cleanupReady;
   }
   if(!cleanupReady) {
      for(int c=0;c<ArraySize(charts);c++) if(changed[c]) ChartRedraw(charts[c]);
      LogRetry("cleanup",timerGap,startedAt);
      return;
   }
   ulong cleanupDoneAt=GetTickCount64();
   int count=ArraySize(inputMarkers),priorityCount=0;
   bool found[],ready[],priority[];
   ArrayResize(found,count);ArrayResize(ready,count);ArrayResize(priority,count);
   ArrayInitialize(found,false);ArrayInitialize(ready,true);ArrayInitialize(priority,false);
   if(prioritize) for(int i=0;i<count;i++) {
      bool unchanged=false;
      for(int j=0;j<ArraySize(previousIds);j++) {
         if(inputMarkers[i].id!=previousIds[j]) continue;
         unchanged=inputMarkers[i].symbol==previousSymbols[j] && inputMarkers[i].revision==previousRevisions[j];
         break;
      }
      priority[i]=!unchanged;
      if(!unchanged) priorityCount++;
   }
   string ack=RECORDER_ROOT+"iscc-candle-levels-ack-"+IntegerToString(account)+"-"+revision+".csv";
   ulong firstAckAt=0;
   if(priorityCount>0 && priorityCount<count) {
      AuditMarkers(charts,symbols,changed,priority,true,found,ready);
      // Other rows stay pending until this cycle actually verifies them.
      for(int i=0;i<count;i++) if(found[i] && ready[i]) {
         if(WriteAck(ack,generation,protocol,found,ready)) firstAckAt=GetTickCount64();
         break;
      }
   } else ArrayInitialize(priority,false);
   AuditMarkers(charts,symbols,changed,priority,false,found,ready);
   if(!WriteAck(ack,generation,protocol,found,ready)) {
      LogRetry("ack",timerGap,startedAt);
      return;
   }
   if(ArrayResize(previousIds,count)!=count || ArrayResize(previousSymbols,count)!=count
      || ArrayResize(previousRevisions,count)!=count) cleanupVerified=false;
   else for(int i=0;i<count;i++) {
      previousIds[i]=inputMarkers[i].id;
      previousSymbols[i]=inputMarkers[i].symbol;
      previousRevisions[i]=inputMarkers[i].revision;
   }
   verifiedGeneration=generation;verifiedProtocol=protocol;verifiedTopology=topology;
   lastVerifiedAt=GetTickCount64();
   verified=true;
   for(int i=0;i<count;i++) if(found[i] && !ready[i]) verified=false;
   if(lastVerifiedAt-startedAt>=1000 || timerGap>=2500)
      PrintFormat("ISCC levels verification: total=%I64u ms, timerGap=%I64u ms, input+cleanup=%I64u ms, firstAck=%I64u ms, charts=%d, markers=%d, fullCleanup=%s",
                  lastVerifiedAt-startedAt,timerGap,cleanupDoneAt-startedAt,firstAckAt>0 ? firstAckAt-startedAt : lastVerifiedAt-startedAt,ArraySize(charts),count,
                  fullCleanup?"yes":"no");
   // Periodic orphan discovery runs on stable snapshots after publication.
   // A slow chart call can overrun the budget, so check it before each object.
   if(verified && !stateChanged) SweepOrphans(charts,symbols);
}
