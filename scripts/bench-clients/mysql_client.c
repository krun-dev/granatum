/* Derived from krun-dev/database-benchmarks e8adb5cf72b6572fc39a5a65a60697358e083147 (Apache-2.0; modified for warm scans, round seeds, and isolated setup). */
/* Same deterministic SQL workload as pg_client.c and Granatum's benchmark.
 * No client headers required: resolve the official libmysqlclient dynamically. */
#define _POSIX_C_SOURCE 200809L
#include <dlfcn.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
typedef struct st_mysql MYSQL;
typedef struct st_mysql_res MYSQL_RES;
#define FN(r,n,a) static r (*n) a
FN(MYSQL *,mysql_init,(MYSQL *));
FN(MYSQL *,mysql_real_connect,(MYSQL *,const char *,const char *,const char *,const char *,unsigned int,const char *,unsigned long));
FN(int,mysql_real_query,(MYSQL *,const char *,unsigned long));
FN(MYSQL_RES *,mysql_store_result,(MYSQL *));
FN(char **,mysql_fetch_row,(MYSQL_RES *));
FN(unsigned long long,mysql_num_rows,(MYSQL_RES *));
FN(void,mysql_free_result,(MYSQL_RES *));
FN(int,mysql_next_result,(MYSQL *));
FN(unsigned int,mysql_field_count,(MYSQL *));
FN(const char *,mysql_error,(MYSQL *));
FN(void,mysql_close,(MYSQL *));
FN(int,mysql_options,(MYSQL *,int,const void *));
FN(const char *,mysql_get_ssl_cipher,(MYSQL *));
static MYSQL *db;
static double now(void){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec+t.tv_nsec/1e9;}
static uint64_t next(uint64_t *s){*s^=*s<<13;*s^=*s>>7;*s^=*s<<17;return *s;}
static void payload_hex(unsigned id,char *out,unsigned count){
 const char *hex="0123456789abcdef";uint64_t s=id^UINT64_C(0x5a17927439af8bc1);
 for(unsigned i=0;i<count;i+=8){uint64_t w=next(&s);for(unsigned j=0;j<8&&i+j<count;j++){unsigned b=(w>>(8*j))&255;*out++=hex[b>>4];*out++=hex[b&15];}}*out=0;
}
static void query(const char *sql,char *value,size_t cap){
 if(value&&cap)value[0]=0;
 if(mysql_real_query(db,sql,strlen(sql))){fprintf(stderr,"SQL failed: %s\n",mysql_error(db));exit(2);}
 do{
  MYSQL_RES *r=mysql_store_result(db);
  if(r){if(value&&cap){char **row=mysql_fetch_row(r);if(!row||!row[0]||mysql_num_rows(r)!=1){fprintf(stderr,"Expected one result row\n");exit(3);}snprintf(value,cap,"%s",row[0]);}mysql_free_result(r);}
  else if(mysql_field_count(db)){fprintf(stderr,"Result failed: %s\n",mysql_error(db));exit(2);}
  int n=mysql_next_result(db);if(n<0)break;if(n>0){fprintf(stderr,"Next result failed: %s\n",mysql_error(db));exit(2);}
 }while(1);
}
static void check(const char *sql,const char *expected){char got[256];query(sql,got,sizeof got);if(strcmp(got,expected)){fprintf(stderr,"Validation mismatch: %s vs %s\n",got,expected);exit(3);}}
static int cmp(const void *a,const void *b){double x=*(double*)a,y=*(double*)b;return (x>y)-(x<y);}
int main(int argc,char **argv){
 if(argc<4){fprintf(stderr,"mysql_client PORT ACTION ROWS [SAMPLES] [BATCH]\n");return 1;}
 void *lib=dlopen(getenv("MYSQL_CLIENT_LIB"),RTLD_NOW);if(!lib){fprintf(stderr,"dlopen: %s\n",dlerror());return 1;}
#define LOAD(n) do{*(void**)(&n)=dlsym(lib,#n);if(!n)abort();}while(0)
 LOAD(mysql_init);LOAD(mysql_real_connect);LOAD(mysql_real_query);LOAD(mysql_store_result);LOAD(mysql_fetch_row);LOAD(mysql_num_rows);LOAD(mysql_free_result);LOAD(mysql_next_result);LOAD(mysql_field_count);LOAD(mysql_error);LOAD(mysql_close);
 LOAD(mysql_options);LOAD(mysql_get_ssl_cipher);
 double t=now();db=mysql_init(NULL);
 if(getenv("UNIFIED_MYSQL_DISABLE_TLS")){
  /* Values verified against this fixture's official MySQL 8.4.0 mysql.h. */
  int ssl_mode_disabled=1;
  if(mysql_options(db,35,&ssl_mode_disabled)){fprintf(stderr,"Cannot disable client TLS\n");return 2;}
 }
 if(!mysql_real_connect(db,"127.0.0.1","root","",!strcmp(argv[2],"bootstrap")?NULL:"bench",atoi(argv[1]),NULL,1UL<<16)){fprintf(stderr,"connect: %s\n",mysql_error(db));return 2;}
 if(getenv("UNIFIED_MYSQL_DISABLE_TLS")&&mysql_get_ssl_cipher(db)){fprintf(stderr,"Unexpected TLS on plaintext benchmark\n");return 2;}
 double connection_ms=(now()-t)*1000;const char *action=argv[2];
 if(!strcmp(action,"bootstrap")){query("CREATE DATABASE bench",NULL,0);mysql_close(db);return 0;}
 if(!strcmp(action,"sql")){char got[4096];query(argv[3],got,sizeof got);puts(got);mysql_close(db);return 0;}
 unsigned rows=strtoul(argv[3],0,10),samples=argc>4?strtoul(argv[4],0,10):1000,batch=argc>5?strtoul(argv[5],0,10):1;
 if(rows<1024||!samples||!batch||batch>1000)return 1;
 char *sql=malloc(1024*1024);
 if(!strcmp(action,"load")){
  query("CREATE TABLE kv(id BIGINT PRIMARY KEY,n BIGINT NOT NULL,payload BLOB NOT NULL,INDEX kv_n(n)) ENGINE=InnoDB ROW_FORMAT=DYNAMIC",NULL,0);
  t=now();
  for(unsigned low=1;low<=rows;low+=100){char *p=sql;p+=sprintf(p,"BEGIN;INSERT INTO kv VALUES ");
   for(unsigned id=low;id<=rows&&id<low+100;id++){p+=sprintf(p,"%s(%u,%u,X'",id==low?"":",",id,id);payload_hex(id,p,1024);p+=2048;p+=sprintf(p,"')");}sprintf(p,";COMMIT;");query(sql,NULL,0);
  }
  double wall=now()-t;char expected[128];snprintf(expected,sizeof expected,"%u:%llu",rows,(unsigned long long)rows*(rows+1)/2);
  check("SELECT CONCAT(COUNT(*),':',SUM(n)) FROM kv",expected);
  query("ANALYZE TABLE kv",NULL,0);
  printf("{\"action\":\"load\",\"rows\":%u,\"wall_seconds\":%.9f,\"validation\":true}\n",rows,wall);free(sql);mysql_close(db);return 0;
 }
 if(getenv("BENCH_WARM_SCAN"))query("SELECT SUM(OCTET_LENGTH(payload)) FROM kv",NULL,0);
 int writes=!strcmp(action,"writes");if(!writes&&strcmp(action,"random")&&strcmp(action,"range"))return 1;
 unsigned long long before=1024ULL*1025/2;
 if(writes){const char *previous=getenv("BENCH_PREVIOUS_UPDATES");before+=previous?strtoull(previous,0,10):0;}
 double *durations=calloc(samples,sizeof(double)),*sorted=calloc(samples,sizeof(double));uint64_t rng=getenv("BENCH_SEED")?strtoull(getenv("BENCH_SEED"),NULL,10):UINT64_C(0xf6371aab6c92041d);
 t=now();
 for(unsigned i=0;i<samples;i++){
  uint64_t random=next(&rng);char expected[128]={0},got[128]={0};
  if(writes){char *p=sql;p+=sprintf(p,"BEGIN;");for(unsigned j=0;j<batch;j++)p+=sprintf(p,"UPDATE kv SET n=n+1 WHERE id=%u;",1+(i*batch+j)%1024);sprintf(p,"COMMIT;");}
  else if(!strcmp(action,"range")){unsigned low=1+random%(rows-999);sprintf(sql,"SELECT SUM(OCTET_LENGTH(payload)) FROM kv WHERE id BETWEEN %u AND %u",low,low+999);strcpy(expected,"1024000");}
  else{unsigned id=1+random%rows;sprintf(sql,"SELECT CONCAT(OCTET_LENGTH(payload),':',LOWER(HEX(SUBSTRING(payload,1,8)))) FROM kv WHERE id=%u",id);strcpy(expected,"1024:");payload_hex(id,expected+5,8);}
  double op=now();query(sql,writes?NULL:got,sizeof got);durations[i]=(now()-op)*1000;
  if(!writes&&strcmp(got,expected)){fprintf(stderr,"Sample validation failed at %u\n",i);return 3;}
 }
 double wall=now()-t;
 if(writes){char expected[128];snprintf(expected,sizeof expected,"%llu",before+(unsigned long long)samples*batch);check("SELECT SUM(n) FROM kv WHERE id<=1024",expected);}
 memcpy(sorted,durations,samples*sizeof(double));qsort(sorted,samples,sizeof(double),cmp);
 printf("{\"action\":\"%s\",\"rows\":%u,\"batch\":%u,\"count\":%u,\"p50_ms\":%.9f,\"p95_ms\":%.9f,\"p99_ms\":%.9f,\"max_ms\":%.9f,\"wall_seconds\":%.9f,\"wall_ops_per_second\":%.9f,\"connection_ms\":%.9f,\"validation\":true,\"samples_ms\":[",action,rows,batch,samples,sorted[(samples+1)/2-1],sorted[(95*samples+99)/100-1],sorted[(99*samples+99)/100-1],sorted[samples-1],wall,samples/wall,connection_ms);
 for(unsigned i=0;i<samples;i++){printf("%s%.9f",i?",":"",durations[i]);}
 puts("]}");mysql_close(db);free(sql);free(durations);free(sorted);return 0;
}
