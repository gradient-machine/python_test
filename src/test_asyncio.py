import asyncio
import numpy as np
import time


async def powers_of_two(stop=10):
    """This is like the request generator with QPS = 1.0
       The generated value 2^k is the request sampled from the workload
       Then the next request will not be available until after 1 second
    """
    exponent = 0
    # Will be updated after each element is generated
    start_time = time.perf_counter()

    while exponent < stop:
        gen_time = time.perf_counter()
        y = 2**exponent
        print('---> Start time: {}, Gen time {}: {}, Time elapsed: {} seconds'.format(
            start_time, y, gen_time, gen_time - start_time))
        start_time = gen_time
        yield y
        # Simulate some asynchronous work
        exponent += 1
        await asyncio.sleep(1)


async def logs_base_two(x):
    """Simulating the submission of the http request represented by x
       After parsing, here done by the log2(x), the parsed output of 
       the http request is returned
    """
    start_time = time.perf_counter()

    # Simulating network access to get some data
    await asyncio.sleep(4)
  
    # Based on the network access result, generate the final output
    # This is like the parsed output of an async http request
    y = np.log2(x)
    response_time = time.perf_counter()

    print('Simulated http request for x = {} sent at {}, has response {} returned at {}, Time elaspsed: {}'.format(
        x, start_time, y, response_time, response_time - start_time))

    return y


async def main_to_test_create_task():
    tasks = []
    # Actually here the coro chaining pattern is already used
    async for i in powers_of_two(5):
        # The coro logs_base_two will be wrapped as a task scheduled to be run
        # Right after the generator generates an element, this coro will be 
        # scheduled as a task and it is indeed executed. Even if we do not 
        # call asyncio.gather(), we still see the log printed from within the
        # logs_base_two coro indicating they were executed. 
        # But if the interval between generations of elements is too short,
        # say 1ms, and then 5 elements are generated within 5ms (because the
        # request sending simulating coro logs_base_two are non-blocking async)
        # the logs_base_two takes 4 seconds to print its own log, and therefore
        # we won't event see the logs from them. If the interval between the gens
        # is set to 1, then after 4 elements are generated, the logs_base_two() 
        # coro has completed because of the 4x1 seconds and we see the log.
        tasks.append(asyncio.create_task(logs_base_two(i)))
    # If no asyncio.gather(), the tasks will be cancelled later
    # This can be confirmed by having no info printed from the coro
    # NOTE: Donot format await, otherwise 
    #       _GatheringFuture exception was never retrieved
    #       future: <_GatheringFuture finished exception=CancelledError()>
    #       asyncio.exceptions.CancelledError
    # responses = await asyncio.gather(*tasks)
    print('#' * 80)
    # print('Final output: {}'.format(responses))


async def main():
    g = []
    async for i in powers_of_two(5):
        g.append(i)
        # Print within each iter, it shows that the first element is
        # generated immediately, and it is the generation of the second
        # that needs to wait 1 second, during which there can be other
        # task to run, i.e. the coro power_of_two will give up control
        print(g)
    # f = [j async for j in powers_of_two(5) if not (j // 3 % 5)]
    # print(f)


if __name__ == '__main__':
    # asyncio.run(main())
    asyncio.run(main_to_test_create_task())
    # [1, 2, 4, 8, 16]
    # [1, 2, 16]
