const {gunzip}=require('zlib');
// Bound both compressed input and decompressed output, including command replies.
const MAX_REPLY_BYTES=4*1024*1024;

function decodeReadGzip(bytes,limit=MAX_REPLY_BYTES) {
  if(!Number.isSafeInteger(limit)||limit<1||limit>MAX_REPLY_BYTES||!Buffer.isBuffer(bytes)||bytes.length>limit)return Promise.reject(Error('Слишком большой ответ MT5'));
  return new Promise((resolve,reject)=>gunzip(bytes,{maxOutputLength:limit},(error,decoded)=>{
    if(error)reject(Error('Повреждённый или слишком большой сжатый ответ MT5'));
    else resolve(decoded.toString('utf8'));
  }));
}
module.exports={decodeReadGzip,MAX_REPLY_BYTES};
