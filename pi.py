##CPU Specs: Intel Core i5-5257U @ 2.70GHz, 2 cores, 4 threads

# Monte Carlo Pi Calculator with Ray
# How it works: I create a square from -1 to 1 and inside this square there is a circle with radius 1
#I throw random points into the square and count how many points land inside the circle. The ratio gives me pi/4 so I multiply by 4 to get pi
# Why I use Ray: Ray lets me split the work between multiple workers and each worker calculates some points at the same time which makes the program faster
# Why I chose these numbers: 10 million points gives good accuracy but runs fast enough
# I test with 2 actors for simple parallelism and 6 actors to see if more workers make it faster

import ray
import random
import time

@ray.remote
class PiCalculator:
    def calculate(self,points):
        inside=0
        for _ in range(points):
            x=random.uniform(-1,1)
            y=random.uniform(-1,1)
            # check if the point is inside the circle using formula x^2 + y^2 <= 1
            if x*x+y*y<=1:
                inside+=1
        return inside

def with_actors(num_actors,total_points):
    # divide total points between all actors so each actor gets equal work
    points_per_actor=total_points//num_actors
    actors=[PiCalculator.remote() for _ in range(num_actors)]
    # ray.get waits for all actors to finish and collects their results
    results=ray.get([a.calculate.remote(points_per_actor) for a in actors])
    total_inside=sum(results)
    # multiply by 4 because the ratio of circle area to square area is pi/4
    return 4*total_inside/total_points

ray.init()

total=10_000_000

print(f"Calculating pi with {total:,} random points")
print()

#test with 1-8 actors
times = {}
for num in range(1, 9):
    start = time.time()
    pi = with_actors(num, total)
    t = time.time() - start
    times[num] = t
    print(f"With {num} actor(s): pi = {pi:.6f}, time = {t:.2f} seconds")

print()
# find the best configuration
best_num = min(times, key=times.get)
best_time = times[best_num]
print(f"Best configuration:{best_num} actors with {best_time:.2f} seconds")
print(f"Speedup compared to 1 actor: {times[1]/best_time:.2f}x")


#  My result:  
# With 1 actor(s): pi = 3.141169, time = 13.40 seconds
# With 2 actor(s): pi = 3.141845, time = 7.94 seconds
# With 3 actor(s): pi = 3.142626, time = 8.91 seconds
# With 4 actor(s): pi = 3.142150, time = 9.10 seconds
# With 5 actor(s): pi = 3.141498, time = 67.73 seconds
# With 6 actor(s): pi = 3.140796, time = 68.22 seconds
# With 7 actor(s): pi = 3.140847, time = 68.90 seconds
# With 8 actor(s): pi = 3.141847, time = 68.82 seconds

#Best configuration:2 actors with 7.94 seconds
# Speedup compared to 1 actor: 1.69x
