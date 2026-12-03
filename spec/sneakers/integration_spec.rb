require 'spec_helper'
require 'sneakers'
require 'sneakers/runner'
require 'fixtures/integration_worker'

require "rabbitmq/http/client"
require 'timeout'


describe "integration" do
  describe 'first' do
    before :each do
      skip unless ENV['INTEGRATION']
      prepare
    end

    def integration_log(msg)
      puts msg if ENV['INTEGRATION_LOG']
    end

    def rmq_addr
      @rmq_addr ||= compose_or_localhost("rabbitmq")
    end

    def admin
      @admin ||=
        begin
          puts "RABBITMQ is at #{rmq_addr}"
          RabbitMQ::HTTP::Client.new("http://#{rmq_addr}:15672/", username: "guest", password: "guest")
        rescue
          fail "Rabbitmq admin seems to not exist? you better be running this on Travis or Docker. proceeding.\n#{$!}"
        end
    end

    def prepare
      # clean up all integration queues; admin interface must be installed
      # in integration env
      qs = admin.list_queues
      qs.each do |q|
        name = q.name
        if name.start_with? 'integration_'
          admin.delete_queue('/', name)
          integration_log "cleaning up #{name}."
        end
      end

      Sneakers.clear!
      Sneakers.configure(:amqp => "amqp://guest:guest@#{rmq_addr}:5672")
      Sneakers.logger.level = Logger::ERROR

      # configure integration worker on a random generated queue
      random_queue = "integration_#{rand(10**36).to_s(36)}"

      redis_addr = compose_or_localhost("redis")
      @redis = Redis.new(:host => redis_addr)
      @redis.del(random_queue)
      IntegrationWorker.from_queue(random_queue)
    end

    def assert_all_accounted_for(opts)
      integration_log 'waiting for publishes to stabilize (5s).'
      sleep 5

      integration_log "polling for changes (max #{opts[:within_sec]}s)."
      pid = opts[:pid]
      opts[:within_sec].times do
        sleep 1
        count = @redis.get(opts[:queue]).to_i
        if count == opts[:jobs]
          integration_log "#{count} jobs accounted for successfully."
          Process.kill("TERM", pid)
          sleep 1
          return
        end
      end

      integration_log "failed test. killing off workers."
      Process.kill("TERM", pid)
      sleep 1
      fail "incomplete!"
    end

    def start_worker(w)
      integration_log "starting workers."
      r = Sneakers::Runner.new([w])
      pid = fork {
         r.run
      }

      integration_log "waiting for workers to stabilize (5s)."
      sleep 5

      pid
    end

    def consumers_count
      qs = admin.list_queues
      qs.each do |q|
        if q.name.start_with? 'integration_'
          return [q.consumers, q.name]
        end
      end
      return [0, nil]
    end

    def assert_any_consumers(consumers_should_be_there, maximum_wait_time = 15)
      Timeout::timeout(maximum_wait_time) do
        loop do
          consumers, queue = consumers_count
          fail 'no queues so no consumers' if consumers_should_be_there && !queue
          puts "We see #{consumers} consumers on #{queue}"
          (consumers_should_be_there == consumers.zero?) ? sleep(1) : return
        end
      end
    rescue Timeout::Error
      fail "Consumers should #{'not' unless consumers_should_be_there} be here but #{consumers} consumers were after #{maximum_wait_time}s waiting."
    end

    it 'should be possible to terminate when queue is full' do
      job_count = 40000

      pid = start_worker(IntegrationWorker)
      Process.kill("TERM", pid)

      integration_log "publishing #{job_count} messages..."
      p = Sneakers::Publisher.new
      job_count.times do |i|
        p.publish("m #{i}", to_queue: IntegrationWorker.queue_name)
      end

      pid = start_worker(IntegrationWorker)
      assert_any_consumers true
      integration_log "Killing #{pid} now!"
      Process.kill("TERM", pid)
      assert_any_consumers false
    end

    it 'should pull down 100 jobs from a real queue' do
      job_count = 100

      pid = start_worker(IntegrationWorker)

      integration_log "publishing..."
      p = Sneakers::Publisher.new
      job_count.times do |i|
        p.publish("m #{i}", to_queue: IntegrationWorker.queue_name)
      end

      assert_all_accounted_for(
         queue: IntegrationWorker.queue_name,
         pid: pid,
         within_sec: 15,
         jobs: job_count,
      )
    end

  end

  describe 'unsubscribe after the broker closed the channel' do
    before :each do
      skip unless ENV['INTEGRATION']
    end

    def amqp_url
      ENV.fetch('INTEGRATION_AMQP_URL') { "amqp://guest:guest@#{compose_or_localhost("rabbitmq")}:5672" }
    end

    it 'does not cancel the consumer and keeps the connection open' do
      Sneakers.clear!
      Sneakers.configure(:amqp => amqp_url)
      Sneakers.logger.level = Logger::ERROR

      bunny = Bunny.new(amqp_url, :logger => Sneakers.logger)
      bunny.start
      queue_name = "integration_#{rand(10**36).to_s(36)}"
      queue = Sneakers::Queue.new(queue_name, Sneakers::CONFIG.merge(
        :connection => bunny,
        :exchange => '',
        :queue_options => { :durable => false, :auto_delete => true }
      ))
      worker = Object.new
      stub(worker).opts { {} }
      queue.subscribe(worker)

      # A passive declare of a missing queue makes the broker close only this channel.
      _(proc { queue.channel.queue_declare("#{queue_name}_missing", :passive => true) }).must_raise Bunny::NotFound
      _(queue.channel.open?).must_equal false

      queue.unsubscribe

      _(queue.instance_variable_get(:@consumer)).must_be_nil
      # A round trip on a new channel proves that the broker did not close the connection.
      bunny.create_channel.close
      _(bunny.open?).must_equal true
    ensure
      bunny.close if bunny && bunny.open?
    end
  end
end
