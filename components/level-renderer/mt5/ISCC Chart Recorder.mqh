const string RECORDER_ROOT="ISCC\\ChartRecorder\\";
const string RECORDER_SCHEMA="ISCC_CHART_RECORDER";

bool RecorderSelected(long account,string brokerServer,string &revision) {
   revision="";
   int file=FileOpen(RECORDER_ROOT+"route.tsv",FILE_READ|FILE_TXT|FILE_ANSI|FILE_SHARE_READ|FILE_COMMON,0,CP_UTF8);
   if(file==INVALID_HANDLE) return false;
   string line=FileReadString(file),fields[];
   FileClose(file);StringReplace(line,"\r","");
   if(StringSplit(line,'\t',fields)!=4 || fields[0]!=RECORDER_SCHEMA || StringLen(fields[1])!=32 || fields[3]!=brokerServer) return false;
   revision=fields[1];
   return fields[2]==IntegerToString(account);
}

void RecorderHeartbeat(long account,string brokerServer,string worker,string revision,bool active,bool ready) {
   if(account<=0 || revision=="") return;
   string name=RECORDER_ROOT+IntegerToString(account)+"-"+worker+".tsv";
   if(!ready) { FileDelete(name,FILE_COMMON);return; }
   int file=FileOpen(name+".tmp",FILE_WRITE|FILE_TXT|FILE_ANSI|FILE_COMMON,0,CP_UTF8);
   if(file==INVALID_HANDLE) return;
   bool written=FileWriteString(file,RECORDER_SCHEMA+"\t"+brokerServer+"\t"+revision+"\t"+(active?"1":"0")+"\n")>0;
   FileClose(file);
   if(written) FileMove(name+".tmp",FILE_COMMON,name,FILE_COMMON|FILE_REWRITE);
}
