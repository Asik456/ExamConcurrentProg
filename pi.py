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

#test with 2 actors 
start=time.time()
pi2=with_actors(2, total)
time2=time.time()-start
print(f"With 2 actors: pi = {pi2:.6f}, time = {time2:.2f} seconds")

#test with 6 actors 
start=time.time()
pi6=with_actors(6,total)
time6=time.time()-start
print(f"With 6 actors: pi = {pi6:.6f}, time = {time6:.2f} seconds")

print()
#  comparing
better=time6/time2
if time2<time6:
    print(f"Result: 2 actors is {better:.2f}x faster")
else:
    print(f"Result: 6 actors is {better:.2f}x faster")

ray.shutdown()


#  My result:  
# With 2 actors: pi = 3.141446, time = 6.48 seconds
# With 6 actors: pi = 3.141592, time = 9.20 seconds

# Result: 2 actors is 1.42x faster
# Using more actors doesn't always mean faster because it depends on how many CPU cores you have
