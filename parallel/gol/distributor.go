package gol

import (
	"fmt"
	"sync"
	"time"

	"uk.ac.bris.cs/gameoflife/util"
)

type Job struct {
	StartRow  int
	EndRow    int
	World     [][]byte
	NextWorld [][]byte
}

type distributorChannels struct {
	events     chan<- Event
	ioCommand  chan<- ioCommand
	ioIdle     <-chan bool
	ioFilename chan<- string
	ioOutput   chan<- uint8
	ioInput    <-chan uint8
    keyPresses <-chan rune 
}

// Finds num of neighbours

func findNumOfNeighbours(row, col int, p Params, world [][]byte) int {
	up := row - 1
	if up < 0 {
		up = p.ImageHeight - 1
	}

	down := row + 1
	if down >= p.ImageHeight {
		down = 0
	}

	left := col - 1
	if left < 0 {
		left = p.ImageWidth - 1
	}

	right := col + 1
	if right >= p.ImageWidth {
		right = 0
	}

	neighbours := 0

	if world[up][left] == 255 {
		neighbours++
	}
	if world[up][col] == 255 {
		neighbours++
	}
	if world[up][right] == 255 {
		neighbours++
	}

	if world[row][left] == 255 {
		neighbours++
	}
	if world[row][right] == 255 {
		neighbours++
	}

	if world[down][left] == 255 {
		neighbours++
	}
	if world[down][col] == 255 {
		neighbours++
	}
	if world[down][right] == 255 {
		neighbours++
	}

	return neighbours
}


// Creates empty world
func makeWorld(rows, cols int) [][]byte {
	world := make([][]byte, rows)

	for i := range world {
		world[i] = make([]byte, cols)
	}

	return world
}

// Sends the changed cells to the GUI
func sendCellChanges(p Params, c distributorChannels, oldWorld, newWorld [][]byte, completedTurns int) {
	completedTurns++
	for y := 0; y < p.ImageHeight; y++ {
		for x := 0; x < p.ImageWidth; x++ {
			if oldWorld[y][x] != newWorld[y][x] {
				c.events <- CellFlipped{
					CompletedTurns: completedTurns,
					Cell:           util.Cell{X: x, Y: y},
				}
			}
		}
	}
}

// Sends the final state of the game to the GUI
func sendFinalState(p Params, c distributorChannels, world [][]byte, turn int) {
	alive := make([]util.Cell, 0)

	for y := 0; y < p.ImageHeight; y++ {
		for x := 0; x < p.ImageWidth; x++ {
			if world[y][x] == 255 {
				alive = append(alive, util.Cell{X: x, Y: y})
			}
		}
	}

	c.events <- FinalTurnComplete{
		CompletedTurns: turn,
		Alive:          alive,
	}
}

func loadWorld(p Params, c distributorChannels) [][]byte {
	world := makeWorld(p.ImageHeight, p.ImageWidth)

	filename := fmt.Sprintf("%dx%d", p.ImageWidth, p.ImageHeight)

	c.ioCommand <- ioInput
	c.ioFilename <- filename

	for y := 0; y < p.ImageHeight; y++ {
		for x := 0; x < p.ImageWidth; x++ {
			world[y][x] = <-c.ioInput

			if world[y][x] == 255 {
				c.events <- CellFlipped{
					CompletedTurns: 0,
					Cell:           util.Cell{X: x, Y: y},
				}
			}
		}
	}

	return world
}

func calculateRows(startRow int, endRow int, p Params, world [][]byte, nextWorld [][]byte) {
	for y := startRow; y < endRow; y++ {
		for x := range world[y] {
			neighbours := findNumOfNeighbours(y, x, p, world)

			switch {
			case world[y][x] == 255 && (neighbours == 2 || neighbours == 3):
				nextWorld[y][x] = 255

			case world[y][x] == 0 && neighbours == 3:
				nextWorld[y][x] = 255

			default:
				nextWorld[y][x] = 0
			}
		}
	}
}

func worker(p Params, jobs <-chan Job, done chan<- bool, wg *sync.WaitGroup) {

	defer wg.Done()

	for job := range jobs {
		calculateRows(job.StartRow, job.EndRow, p, job.World, job.NextWorld)
		done <- true
	}
}

// Counts the number of alive cells in the world
func countAliveCells(world [][]byte) int {
	alive := 0

	for y := range world {
		for x := range world[y] {
			if world[y][x] == 255 {
				alive++
			}
		}
	}

	return alive
}

func outputPGM(p Params, c distributorChannels, world [][]byte, turn int) {
	filename := fmt.Sprintf("%dx%dx%d", p.ImageWidth, p.ImageHeight, turn)

	c.ioCommand <- ioOutput
	c.ioFilename <- filename

	for y := 0; y < p.ImageHeight; y++ {
		for x := 0; x < p.ImageWidth; x++ {
			c.ioOutput <- world[y][x]
		}
	}

	c.ioCommand <- ioCheckIdle
	<-c.ioIdle

	c.events <- ImageOutputComplete{
		CompletedTurns: turn,
		Filename:       filename,
	}
}

// distributor divides the work between workers and interacts with other goroutines.
func distributor(p Params, c distributorChannels) {

	turn := 0

	// Select correct file
	world := loadWorld(p, c)

	c.events <- StateChange{turn, Executing}

	// Initialise 2 second ticker

	var mu sync.Mutex
	currentAlive := countAliveCells(world)
	currentTurn := turn

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	doneChan := make(chan bool)

	// Initialise goroutine for ticker

	go func() {
		for {
			select {
			case <-ticker.C:
				mu.Lock()
				alive := currentAlive
				turn := currentTurn
				mu.Unlock()

				c.events <- AliveCellsCount{
					CompletedTurns: turn,
					CellsCount:     alive,
				}

			case <-doneChan:
				return
			}
		}
	}()

	jobs := make(chan Job)
	done := make(chan bool)

	var wg sync.WaitGroup

	for i := 0; i < p.Threads; i++ {
		wg.Add(1)
		go worker(p, jobs, done, &wg)
	}

    paused := false
    quit := false

	//initialise nextWorld
	nextWorld := makeWorld(p.ImageHeight, p.ImageWidth)
    //main GoL loop
	for turn < p.Turns && !quit{

        if paused{
            key := <- c.keyPresses

            switch key{
            case 'p':
                paused = false
                c.events <- StateChange{turn,Executing}
            case 's':
                outputPGM(p,c,world,turn)
            case'q':
                quit = true
            }
        } else {

            select {
            case key := <-c.keyPresses:

                switch key {
                case 'p':
                    paused = true
                    c.events <- StateChange{turn, Paused}

                case 's':
                    outputPGM(p, c, world, turn)

                case 'q':
                    quit = true
                }

            default:
            }
        }

        if !paused && !quit{


		    // Give each worker a section of the image
		    for i := 0; i < p.Threads; i++ {

			    startRow := i * p.ImageHeight / p.Threads
			    endRow := (i + 1) * p.ImageHeight / p.Threads

			    jobs <- Job{
				    StartRow:  startRow,
				    EndRow:    endRow,
				    World:     world,
				    NextWorld: nextWorld,
			    }
		    }

		    // Wait for every worker to finish
		    for i := 0; i < p.Threads; i++ {
			    <-done
		    }

		    sendCellChanges(p, c, world, nextWorld, turn)

		    world, nextWorld = nextWorld, world
		    turn++

		    mu.Lock()
		    currentAlive = countAliveCells(world)
		    currentTurn = turn
		    mu.Unlock()

		    c.events <- TurnComplete{CompletedTurns: turn}
		
        }

	}

	close(doneChan)

	// Output PGM

	outputPGM(p, c, world, turn)

	// TODO: Report the final state using FinalTurnCompleteEvent.

	close(jobs)
	//make sure every worker goRoutine completely finished and exited
	wg.Wait()
	sendFinalState(p, c, world, turn)

	// Make sure that the Io has finished any output before exiting.
	c.ioCommand <- ioCheckIdle
	<-c.ioIdle

	c.events <- StateChange{turn, Quitting}

	// Close the channel to stop the SDL goroutine gracefully. Removing may cause deadlock.
	close(c.events)
}