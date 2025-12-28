#include <stdint.h>
#include <freertos/FreeRTOS.h>


typedef void *SyncMemory;

typedef struct Synchroniser
{
	bool is_owned;
	SemaphoreHandle_t master_mutex;
	SemaphoreHandle_t sub_mutex;
	TickType_t last_update;
	size_t var_size;
	SyncMemory syncMemory;
} Synchroniser;

typedef enum {
	scFALSE = 0x0, //  Return value of
	scTRUE = 0x1,  //  Read/Write functions

	scSTATE_BUSY, //  State of the subscriber - debug purpose

	scERROR_NOMASTER, //  Errors not linked to the syncronisation
	scERROR_MULTIPLE_MASTER, // An other master use the same syncroniser

	scTIMEOUT_TAKEN_BY_MASTER, // master_mutex was not freed during the given period
	scTIMEOUT_TAKEN_BY_SUB,    // sub_mutex was not freed during the given period
	scTIMEOUT_OUT_DATED_UPDATE // no recent update caughts during the given period
} scCode;

typedef struct Subscriber
{
	TickType_t last_update;
	TickType_t maxLifeSpan;
	void *dest;
	scCode code;
} Subscriber;

typedef struct Master
{
	void *src;
	Synchroniser *sync;
	scCode code;
} Master;


scCode readSync(Subscriber *sub, Synchroniser *sync, TickType_t maxTicksWait);

scCode readSync(Subscriber *sub, Synchroniser *sync, TickType_t maxTicksWait);
{
	sub->code = scSTATE_BUSY;

	if( !sync->is_owned )
	{
		sub->code = scERROR_NOMASTER;
		return scFALSE;
	}

	TickType_t lastValidUpdateTick = sync->last_update + sub->maxLifeSpan;
	scCode exitCode = scFALSE;
	TickType_t tickCount = xTaskGetTickCount();
	TickType_t exitTickCount = tickCount + maxTicksWait;

	do{

		//Syncroniser Free from Master
		if( xSemaphoreTake(&sync->master_mutex,0) == pdTrue )
		{
			//Syncroniser Free from other Sub
			if( xSemaphoreTake(&sync->sub_mutex,0) == pdTrue )
			{
				xSemaphoreGive(&sync->master_mutex); //IMPORTANT : freed after sub_mutex is taken

				//New update?
				if( tickCount <= lastValidUpdateTick )
				{
					memcpy(sub->dest,sync->syncMemory,sync->var_size);
					sub->last_update = sync->last_update;
					xSemaphoreGive(&sync->sub_mutex);
					exitCode = scTRUE;
					break;
				}
				else //Old Update
				{
					exitCode = scTIMEOUT_OUT_DATED_UPDATE;
				}

				xSemaphoreGive(&sync->sub_mutex);
			}
			else //Taken by other Sub
			{
				xSemaphoreGive(&sync->master_mutex);
				exitCode = scTIMEOUT_TAKEN_BY_SUB;
			}
		}
		else //Taken by Master
		{
			exitCode = scTIMEOUT_TAKEN_BY_MASTER;
		}

		// grants no delay is applied if everything fails and maxTicksWait is null
		if( maxTicksWait <= 0 )
			break;

		vTaskDelay(1);

	} while( (tickCount=xTaskGetTickCount()) < exitTickCount );

	sub->code = exitCode;

	if( exitCode != scTRUE )
		return scFALSE;
	return exitCode;
}

scCode writeSyncSrc(Master *master, void *src, TickType_t maxTicksWait);

scCode writeSyncSrc(Master *master, void *src, TickType_t maxTicksWait){

	master->code = scSTATE_BUSY;
	Synchroniser *sync = master->sync;

	if( !sync->is_owned )
	{
		master->code = scERROR_NOMASTER;
		return scFALSE;
	}

	scCode exitCode = scFALSE;
	TickType_t tickCount = xTaskGetTickCount();
	TickType_t entryTickCount = tickCount;
	TickType_t exitTickCount = tickCount + maxTicksWait;

	//Master is cooking
	if( xSemaphoreTake(&sync->master_mutex,0) == pdTrue )
	{
		do{
			//Syncroniser Free from Subs
			if( xSemaphoreTake(&sync->sub_mutex,0) == pdTrue )
			{
				memcpy(sync->syncMemory, src, sync->var_size);
				sync->last_update = entryTickCount;
				xSemaphoreGive(&sync->sub_mutex);
				xSemaphoreGive(&sync->master_mutex);
				exitCode = scTRUE;
				break;
			}
			else //Taken by a Sub
			{
				exitCode = scTIMEOUT_TAKEN_BY_SUB;
			}

			// grants no delay is applied if everything fails and maxTicksWait is null
			if( maxTicksWait <= 0 )
				break;

			vTaskDelay(1);

		} while( (tickCount=xTaskGetTickCount()) < exitTickCount );
	}
	else // I Am The Only Master. Who's this guy ?
	{
		exitCode = scERROR_MULTIPLE_MASTER;
	}

	master->code = exitCode;

	if( exitCode != scTRUE )
		return scFALSE;
	return exitCode;
}

scCode writeSync(Master *master, TickType_t maxTicksWait);

scCode writeSync(Master *master, TickType_t maxTicksWait)
{
	return writeSyncSrc(master, master->src, maxTicksWait);
}




/* TODO
- add beaviors in case of xSemaphoreGive fails
- Add binary semaphore or something around to optimise the wait of an update (binary smphr + 1 tick wait if freed too late before taking it again)
- Change to absolute time instead of relative time / or allow both
- doc maxTickWait(0) exécute 1 fois sans délai

*/